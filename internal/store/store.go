// Package store keeps the desired state: apps, tenants (each an app plus a
// few overrides), the nodes of a cluster and an audit log of every change.
// It is kept in SQLite on every node; in a cluster, every change is a batch
// the cluster's log applies on every node.
package store

import (
	"errors"
	"io"
	"maps"
	"net/netip"
	"time"

	"github.com/PowerPenguini/murder/internal/plugins"
	"github.com/PowerPenguini/murder/internal/spec"
)

// ErrNotFound reports a tenant or app that does not exist.
var ErrNotFound = errors.New("not found")

// ErrExists reports a tenant name that is already taken.
var ErrExists = errors.New("tenant already exists")

// ErrArchived reports a name held by an archived tenant.
var ErrArchived = errors.New("tenant is archived; restore it or purge it")

// ErrNotArchived reports a live tenant where an archived one is required.
var ErrNotArchived = errors.New("tenant is not archived")

// ErrElsewhere refuses work on a tenant another node runs.
var ErrElsewhere = errors.New("the tenant runs on another node")

// ErrConflict reports a change based on an outdated read.
var ErrConflict = errors.New("conflicting change")

// ErrFrozen refuses a change while an upgrade runs: nodes of two releases
// must not exchange changes.
var ErrFrozen = errors.New("changes are frozen")

// ErrInUse reports an app or a node that tenants still run.
var ErrInUse = errors.New("in use")

// ErrForbidden reports a change only root may make.
var ErrForbidden = errors.New("forbidden")

// ErrInvalid refuses input that is not well formed.
var ErrInvalid = errors.New("invalid")

// App is a spec shared by tenants: everything but the tenant's name. Its
// image is pinned.
type App struct {
	Name string      `json:"name"`
	Spec spec.Tenant `json:"spec"`
	// Tag is the tag the image was given as and pinned from, which its
	// registry is asked about; empty when the image was given pinned.
	Tag string `json:"tag,omitempty"`
	// Revision numbers the app's spec; each change stores a new one. 0 is
	// an app stored before revisions, unchanged since.
	Revision int64 `json:"revision,omitempty"`
	// Latest is the tag's newest image in its registry, pinned, while the
	// app runs another one; LatestAt is when it was found. Given to
	// PutAppIf, it is what the registry named just now, which replaces
	// what was found before.
	Latest   string    `json:"latest,omitempty"`
	LatestAt time.Time `json:"latestAt,omitzero"`
	// AllAtOnce, given to PutAppIf, moves every tenant to the change now
	// instead of in waves.
	AllAtOnce bool `json:"-"`
	// First, given to PutAppIf for a change in waves, names tenants that
	// move at once, as its first wave, in the same write: say the broken
	// ones a fix is for. The driver then judges them as it judges a wave,
	// and moves the rest in waves after them.
	First     []string  `json:"-"`
	CreatedAt time.Time `json:"createdAt"`
	UpdatedAt time.Time `json:"updatedAt"`
}

// Revision is one spec an app was stored with.
type Revision struct {
	Revision  int64       `json:"revision"`
	Spec      spec.Tenant `json:"spec"`
	Tag       string      `json:"tag,omitempty"`
	CreatedAt time.Time   `json:"createdAt"`
	Actor     string      `json:"actor"`
}

// Record is one tenant's desired state plus what Murder assigned to it.
type Record struct {
	// Spec is what the tenant runs: its app's spec with its overrides, and
	// its suspension.
	Spec      spec.Tenant    `json:"spec"`
	App       string         `json:"app"`
	Overrides spec.Overrides `json:"overrides"`
	// Sealed holds each generated secret, sealed with the master key,
	// including secrets no longer in the spec: values are only replaced by a
	// rotation and only deleted by a purge.
	Sealed map[string]string `json:"-"`
	// Node runs the tenant and keeps its data.
	Node string `json:"node"`
	// Subnet is the tenant network's IPv4 range; the tenant's address in it
	// is fixed (see runtime.Addresses). A tenant keeps it until it is
	// purged, archived or not, so no other tenant can be routed to a
	// container still running at its address.
	Subnet string `json:"subnet"`
	// DataImage is the image whose container last owned the data. It is
	// observed state: the reconciler sets it and it does not bump Generation.
	DataImage string `json:"dataImage,omitempty"`
	// PreviousImage is the image the data had before DataImage, kept on
	// the node so a rollback needs no registry.
	PreviousImage string `json:"previousImage,omitempty"`
	// MoveTo is the node the tenant is moving to, while a move is under
	// way; MoveHeld is set while it runs nowhere and requests wait for it.
	MoveTo   string `json:"moveTo,omitempty"`
	MoveHeld bool   `json:"moveHeld,omitempty"`
	// Replica is the node that keeps a copy of the tenant's data, sent
	// every few seconds, to run the tenant from if its node fails; never
	// Node. Empty while the cluster has no other node for it.
	Replica string `json:"replica,omitempty"`
	// ReplicaReady is set once the copy on Replica holds the whole data:
	// only then may it take over from the tenant's node.
	ReplicaReady bool `json:"replicaReady,omitempty"`
	// ReplicaNext is the node the copy moves to, to even out the copies
	// the nodes keep: it gets a whole copy while Replica keeps its own,
	// and becomes Replica once that copy is whole.
	ReplicaNext string `json:"replicaNext,omitempty"`
	// Rollout counts the rollouts asked for the tenant; each gives it a new
	// container made as this release of Murder makes them.
	Rollout int64 `json:"rollout,omitempty"`
	// AppRevision is the revision of its app the tenant runs: 0 for the
	// newest; another while a rollout has not reached it, or took it
	// back. BeforeRevision is the one it ran before the rollout that moved
	// it.
	AppRevision    int64 `json:"appRevision,omitempty"`
	BeforeRevision int64 `json:"beforeRevision,omitempty"`
	// Canary tenants take a rollout first; held ones are left out.
	Canary bool `json:"canary,omitempty"`
	Hold   bool `json:"hold,omitempty"`
	// Restore is the image the tenant's data goes back to, from the
	// snapshot taken as its image changed; empty for none.
	Restore string `json:"restore,omitempty"`
	// MovedOn is the node it ran on as its rollout moved it: the one that
	// keeps the snapshot its data can go back to.
	MovedOn string `json:"movedOn,omitempty"`
	// Canonical is the host the edges redirect the tenant's other hosts
	// to: one of its domains, or its own name below the base domain;
	// empty for none.
	Canonical string `json:"canonical,omitempty"`
	// BeforeImage is the image of BeforeRevision, as the tenant composes
	// it: the one its data would go back to. Derived, not stored.
	BeforeImage string `json:"-"`
	// Generation counts changes of the desired state.
	Generation int64     `json:"generation"`
	CreatedAt  time.Time `json:"createdAt"`
	UpdatedAt  time.Time `json:"updatedAt"`
	// ArchivedAt is set while the tenant is archived: out of service, with
	// its data, secrets and overrides kept so it can be restored. Its
	// secrets in particular must survive, because the app's data may be
	// encrypted or signed with them. A restore runs the app's current spec.
	ArchivedAt time.Time `json:"archivedAt,omitzero"`
}

// Archived reports whether the tenant is archived.
func (r Record) Archived() bool { return !r.ArchivedAt.IsZero() }

func (r Record) clone() Record {
	r.Spec.Env = maps.Clone(r.Spec.Env)
	r.Spec.Secrets = maps.Clone(r.Spec.Secrets)
	r.Spec.Tmpfs = maps.Clone(r.Spec.Tmpfs)
	r.Overrides.Env = maps.Clone(r.Overrides.Env)
	r.Overrides.Secrets = maps.Clone(r.Overrides.Secrets)
	r.Sealed = maps.Clone(r.Sealed)
	return r
}

// NewTenant is a tenant to create.
type NewTenant struct {
	Name      string
	App       string
	Overrides spec.Overrides
	// Node runs the tenant; this node if empty.
	Node string
}

// AppIf conditions storing an app, so that a change made meanwhile is not
// overwritten: the zero value stores whatever is stored.
type AppIf struct {
	// Absent stores it only as a new app.
	Absent bool
	// UpdatedAt, if set, stores it only over the app as it was changed last
	// at that time.
	UpdatedAt time.Time
}

// AppChange is the outcome of storing an app.
type AppChange struct {
	App     App
	Created bool
	// Changed is false when the app was stored as it already was.
	Changed bool
	// Tenants are the live tenants the change moves: now, or in waves.
	Tenants []string
	// Rollout is set when they move in waves.
	Rollout bool
}

// Event is one entry of the audit log.
type Event struct {
	ID     int64     `json:"id"`
	At     time.Time `json:"at"`
	Actor  string    `json:"actor"`
	Action string    `json:"action"`
	Tenant string    `json:"tenant,omitempty"`
	App    string    `json:"app,omitempty"`
	Detail string    `json:"detail,omitempty"`
}

// EventQuery selects audit events, newest first.
type EventQuery struct {
	Tenant string
	App    string
	// Before returns only events older than this ID; zero means the newest.
	Before int64
	// Limit caps the result; zero means 100.
	Limit int
}

// Node is one node of a cluster. Every node runs tenants.
type Node struct {
	Name string `json:"name"`
	// Address is where other nodes reach it: host:port on the private
	// network.
	Address   string    `json:"address"`
	CreatedAt time.Time `json:"createdAt"`
	// FailedAt is set when the node's tenants failed over to their
	// replicas, until it answers again; it keeps no copies meanwhile.
	FailedAt time.Time `json:"failedAt,omitzero"`
	// AwayUntil is set while the node restarts on purpose, its agent
	// stopped cleanly: until then it is not failed over for not answering.
	AwayUntil time.Time `json:"awayUntil,omitzero"`
	// CopiesRefusedUntil is set when a copy failed to move to the node:
	// until then no copy moves there.
	CopiesRefusedUntil time.Time `json:"copiesRefusedUntil,omitzero"`
	// Public are the node's public addresses, which the base domain's
	// records name while it serves.
	Public []netip.Addr `json:"public,omitempty"`
	// Tunnel is the node's end of the panel's tunnel, once its panel ran.
	Tunnel *Tunnel `json:"tunnel,omitempty"`
	// Key is the public key of the node's identity, which its cluster
	// certificate must carry: ed25519, in base64. Empty for a node of a
	// release before keys, until it registers its own.
	Key string `json:"key,omitempty"`
}

// Admission lets a host that brought an invitation join as node Name, with
// the identity key Key, until Expires.
type Admission struct {
	Name    string    `json:"name"`
	Key     string    `json:"key"`
	Expires time.Time `json:"expires"`
	Actor   string    `json:"actor"`
}

// Tunnel is a node's end of the panel's WireGuard tunnel.
type Tunnel struct {
	// Address is the node's address in the tunnel, where its panel is.
	Address netip.Addr `json:"address"`
	// Key is the node's WireGuard public key, in base64.
	Key  string `json:"key"`
	Port int    `json:"port"`
}

// Device may reach the panel through its tunnel.
type Device struct {
	Name string `json:"name"`
	// Key is the device's WireGuard public key, in base64; its private key
	// was shown once, when it was added, and kept nowhere.
	Key       string     `json:"key"`
	Address   netip.Addr `json:"address"`
	CreatedAt time.Time  `json:"createdAt"`
	CreatedBy string     `json:"createdBy"`
}

// Failed reports whether the node's tenants failed over and it has not
// answered since.
func (n Node) Failed() bool { return !n.FailedAt.IsZero() }

// FailedOver is the outcome of a failover.
type FailedOver struct {
	// Promoted are the tenants that now run on their replica's node.
	Promoted []string `json:"promoted"`
	// Stranded are the tenants that had no replica to run from: they stay
	// on the failed node.
	Stranded []string `json:"stranded"`
	// Kept are the tenants with a ready copy that stay on the failed node
	// all the same (FailOverTenants), for an operator to decide.
	Kept []string `json:"kept,omitempty"`
}

// Sealer makes a new value for one secret of a tenant and seals it.
type Sealer func(tenant, name string, secret spec.Secret) (string, error)

// Resealer seals a value sealed under context again; changed is false for
// a value it leaves as it is. The contexts are SecretContext for tenants'
// secrets, DomainKeyContext and AccountKeyContext for certificates' and
// ACME accounts' private keys.
type Resealer func(context, sealed string) (resealed string, changed bool, err error)

// Store is the desired state of a node. Reads come from memory and never
// fail; every write is one transaction that also records who made it.
//
// Store is all of it, as the agent's API serves it. A package that needs
// less, as the reconciler, moves, replication and failover do, declares an
// interface of only what it uses, and *SQLite satisfies it.
type Store interface {
	Node() string

	Apps() []App
	App(name string) (App, error)
	// CheckApp checks an app whose image may still be a tag against the
	// tenants it would change, before the image is pulled.
	CheckApp(app App) error
	// PutApp creates or replaces an app. Live tenants it would make invalid
	// block it; live ones whose spec changes get a new generation. Archived
	// tenants are checked when restored.
	PutApp(app App, actor string) (AppChange, error)
	// PutAppIf is PutApp only if the stored app is as cond expects:
	// ErrConflict otherwise, with nothing changed.
	PutAppIf(app App, cond AppIf, actor string) (AppChange, error)
	// DeleteApp removes an app no tenant runs, and its revisions.
	DeleteApp(name, actor string) error
	// Revisions lists the app's recent revisions, newest first.
	Revisions(app string) ([]Revision, error)
	// RestoreRevision stores one of the app's revisions again, as its
	// newest, as PutAppIf would.
	RestoreRevision(app string, revision int64, cond AppIf, allAtOnce bool, actor string) (AppChange, error)
	RestoreRevisionFirst(app string, revision int64, cond AppIf, allAtOnce bool, first []string, actor string) (AppChange, error)

	// Rollouts and Rollout read the apps' newest rollouts; the rest moves
	// them on (see rollouts.go).
	Rollouts() []Rollout
	Rollout(app string) (Rollout, error)
	AdvanceRollout(app string, at RolloutAt, tenants []string, actor string) error
	FinishRollout(app string, at RolloutAt, actor string) error
	PauseRollout(app, reason, actor string) error
	PauseRolloutAt(app string, at RolloutAt, reason, actor string) error
	RolloutState() ([]Rollout, []Record)
	ResumeRollout(app, actor string) error
	AbortRollout(app, reason, actor string) ([]string, error)
	RestoreTenants(app string, tenants []string, actor string) ([]string, error)
	Restored(name, image string) error
	SetFlags(name string, canary, hold *bool, actor string) (Record, error)
	// SetLatest records latest, pinned, as the newest image of tag in its
	// registry, as asked about the app at revision. Nothing changes unless
	// the app is still at that revision, with that tag: an answer older
	// than a change of the app could name an image older than the one it
	// took. An image the app runs already clears what was found. It
	// reports whether it changed anything.
	SetLatest(app, tag, latest string, revision int64, actor string) (bool, error)

	// List returns every tenant, archived ones too, by name.
	List() []Record
	// Get returns a tenant, archived or not.
	Get(name string) (Record, error)
	// Live returns a tenant that is not archived; an archived one is
	// refused with ErrArchived. Anything that acts on a running tenant uses
	// it.
	Live(name string) (Record, error)
	// Create adds a tenant, assigning its subnet. A name held
	// by an archived tenant is refused with ErrArchived.
	Create(tenant NewTenant, actor string) (Record, error)
	// Configure gives a tenant, live or archived, another app or other
	// overrides. With a non-zero generation it refuses, with ErrConflict, a
	// tenant that has changed since. It reports false, and changes nothing,
	// when app and overrides are what is stored.
	Configure(name, app string, overrides spec.Overrides, generation int64, actor string) (Record, bool, error)
	// SetSuspended changes only suspension. It does not validate the spec,
	// so a tenant stored under older rules can still be suspended.
	SetSuspended(name string, suspended bool, actor string) (Record, error)
	// Rotate gives one secret of the tenant's spec a new value.
	Rotate(name, secret, actor string) (Record, error)
	// ResealSecrets seals every tenant's secrets again with reseal, and
	// the private keys of domains' certificates and of ACME accounts, in
	// one change, and says how many changed. A value changed since it was
	// read keeps its new one.
	ResealSecrets(reseal Resealer, actor string) (int, error)
	// Roll has a live tenant's container replaced as it is: what a new
	// release of Murder changed in containers then applies to it.
	Roll(name, actor string) (Record, error)
	// StartMove marks a tenant of this node, live or archived, as moving to
	// another node; HoldMove has requests wait while it runs nowhere;
	// FinishMove gives it to the target, requests still held until it
	// serves there (ReleaseHold); CancelMove leaves it here, and reports
	// whether there was a move to cancel. Cancelling and releasing work
	// while changes are frozen: a frozen state must not strand a tenant.
	StartMove(name, target, actor string) (Record, error)
	HoldMove(name string) error
	FinishMove(name, actor string) (Record, error)
	// StartMoveFenced, FinishMoveFenced and RemoveNodeFenced are those
	// writes for an operation that holds the cluster's lease (see Fence).
	StartMoveFenced(name, target, actor string, fence Fence) (Record, error)
	FinishMoveFenced(name, actor string, fence Fence) (Record, error)
	RemoveNodeFenced(name, actor string, fence Fence) error
	ReleaseHold(name string) error
	CancelMove(name, actor string) (bool, error)
	// PlaceReplicas gives every tenant whose replica is missing, on its own
	// node or on a node no longer in the cluster another node of the
	// cluster to keep its copy: the one keeping the fewest. Tenants that
	// are moving keep theirs. Once every tenant has a whole copy, it
	// moves one copy at a time from a node keeping at least two more than
	// another to that other (ReplicaNext). It reports how many it changed.
	PlaceReplicas(actor string) (int, error)
	// ReplicaReady records that the copy of a tenant on replica holds its
	// whole data, as owner sent it; nothing changes unless replica is
	// still its replica, and owner still runs it and it is not moving.
	ReplicaReady(name, replica, owner string) error
	// ReplicaStale records that a tenant's copy no longer matches its
	// data, replaced from a backup: it is not ready until sent again.
	ReplicaStale(name, why, actor string) error
	// SwitchReplica makes next, the tenant's ReplicaNext, its replica,
	// ready, once next holds the whole data as owner sent it; nothing
	// changes unless next is still its ReplicaNext, and owner still runs
	// it and it is not moving. It reports whether it switched.
	SwitchReplica(name, next, owner string) (bool, error)
	// GiveUpCopy gives up the tenant's copy on node, for why: its
	// ReplicaNext, or its replica while that copy is not whole yet. No
	// copy goes to node for a while. It reports whether it changed
	// anything.
	GiveUpCopy(name, node, why string) (bool, error)
	// FailOver gives every tenant of node, a node confirmed powered off,
	// to its replica's node, and marks node failed: it keeps no copies
	// until NodeBack, once it answers again. Tenants moving away from node
	// stop moving; those moving to it stay where they are.
	FailOver(node, actor string) (FailedOver, error)
	// FailOverTenants is FailOver, giving only the tenants replicas names
	// to their replicas' nodes, each only if its replica is still the one
	// named: the others stay on node, their copies ready (Kept).
	FailOverTenants(node, actor string, replicas map[string]string) (FailedOver, error)
	NodeBack(node, actor string) error
	// MarkFailed marks node failed, without moving its tenants: the copies
	// it kept go elsewhere. It reports whether it changed anything.
	MarkFailed(node, actor string) (bool, error)
	// Away marks node as restarting on purpose until until; a zero until
	// clears it.
	Away(node string, until time.Time) error
	// SetPublic records node's public addresses.
	SetPublic(node string, addresses []netip.Addr) error
	// SetTunnel records node's end of the panel's tunnel.
	SetTunnel(node string, tunnel Tunnel) error
	// Devices lists the devices that may reach the panel.
	Devices() []Device
	// AddDevice lets a device with WireGuard public key reach the panel,
	// at the first free address of network from its 100th on.
	AddDevice(name, key string, network netip.Prefix, actor string) (Device, error)
	RemoveDevice(name, actor string) error

	// The panel's people, passkeys and sessions; see panel.go.
	PanelUsers() []PanelUser
	PanelUser(name string) (PanelUser, error)
	PanelUserByHandle(handle string) (PanelUser, error)
	InvitePanelUser(name, hash string, expires time.Time, actor string) (PanelUser, error)
	Enrollment(hash string) (Enrollment, error)
	AddPasskey(hash string, key Passkey) error
	SetRecoveryCodes(name string, hashes []string, actor string) error
	UsePasskey(id, data string) error
	UsePasskeyIf(id, previous, data string) error
	RemovePasskey(id, actor string) error
	RemovePanelUser(name, actor string) error
	StartPanelSession(session PanelSession) error
	PanelSession(hash string) (PanelSession, error)
	EndPanelSession(hash string) error
	PanelSecret(name string) (string, error)
	// Tenants' own domains (see domains.go): the API adds and removes
	// them; the leader checks them and keeps their certificates.
	Domains() []Domain
	Domain(name string) (Domain, error)
	TenantDomains(tenant string) []Domain
	AddDomain(tenant, name, actor string) (Domain, bool, error)
	RemoveDomain(tenant, name, actor string) error
	CheckDomainNow(tenant, name, actor string) error
	SetCanonical(tenant, host, own, actor string) error
	Revocations() []Revocation
	Challenges() []Challenge
	// Plugins (see plugins.go): installed with their spec and keys, and
	// what tenants used of them, counted from each node's edge.
	Plugins() []Plugin
	Plugin(name string) (Plugin, error)
	PluginTenants(tenant, plugin string) []PluginTenant
	PutPlugin(name string, spec plugins.Spec, manifest *plugins.Manifest, actor string) (Plugin, bool, error)
	// PutPluginSameTarget is PutPlugin, refusing (ErrForbidden) a change of
	// an installed plugin's image or hosts, where its keys go.
	PutPluginSameTarget(name string, spec plugins.Spec, manifest *plugins.Manifest, actor string) (Plugin, bool, error)
	DeletePlugin(name, actor string) error
	SetPluginKey(plugin, tenant, sealed, actor string) error
	SetPluginLimits(plugin, tenant string, limits []plugins.Limit, set bool, actor string) error
	AddPluginUsage(node string, report plugins.Report) (bool, error)
	PluginReported(node, edge string) int64
	PluginTotals(tenants []string, now time.Time) ([]plugins.Total, error)
	PluginUsage(query UsageQuery) ([]plugins.Count, error)
	// Observe records the image that now owns a tenant's data; the one
	// before becomes PreviousImage.
	Observe(name, dataImage string) error
	// Images lists every image a tenant was given or ran, still needed or
	// not; ForgetImage drops one that is gone from the node.
	Images() []string
	ForgetImage(ref string) error

	// Archive takes a live tenant out of service in one write; the
	// reconciler then removes its container and network. Restore brings it
	// back; Forget deletes an archived tenant for good.
	Archive(name, actor string) error
	Restore(name, actor string) (Record, error)
	Forget(name, actor string) error

	// Nodes lists the nodes of the cluster by name; a node outside a
	// cluster has none. PutNode adds a node or changes its address;
	// AddNode adds one that joins, refusing a node of that name at another
	// address, one not admitted and another key for a voter;
	// RemoveNode removes one that runs no tenant, archived or not.
	Nodes() []Node
	// Cluster names the cluster the state belongs to; empty outside one.
	Cluster() string
	PutNode(node Node, actor string) error
	AddNode(node Node, voter func(name string) bool, actor string) error
	RemoveNode(name, actor string) error

	// Frozen says why changes are refused, while an upgrade runs; empty
	// otherwise. Freeze refuses every change but Thaw from then on.
	Frozen() string
	Freeze(reason, actor string) error
	Thaw(actor string) error
	// ThawIf thaws only the freeze for reason and refuses with ErrConflict
	// when another one is in place; ThawOwn thaws only the freeze for
	// reason and leaves another one alone. TakeOverFreeze puts one
	// upgrade's freeze in place of another's, only of that one.
	ThawIf(reason, actor string) error
	ThawOwn(reason, actor string) error
	TakeOverFreeze(from, reason, actor string) error
	// Lease is the cluster's operation lease, expired or not (see Lease).
	// TakeLease has an operation hold it, refused while changes are
	// frozen or another holds it; RenewLease keeps it; ReleaseLease lets
	// go of it once the operation ended; BreakLease takes it away from a
	// holder a person knows is gone.
	Lease() Lease
	TakeLease(kind, detail, actor string) (Lease, error)
	RenewLease(id string) (Lease, error)
	ReleaseLease(id, actor string) error
	BreakLease(id, actor string) (Lease, error)
	// Note records an event, frozen or not.
	Note(action, detail, actor string) error
	// Access records an access to a tenant's data, of an action that
	// starts with "access.", unless frozen, and returns its event (with
	// once, the same access recorded before, if any); Event is the event
	// of an ID; Accesses are the access events of a tenant (all for ""),
	// and those of every tenant, since a time.
	Access(tenant, action, detail, actor string, once bool) (Event, error)
	Event(id int64) (Event, error)
	Accesses(tenant string, since time.Time) ([]Event, error)

	Events(query EventQuery) ([]Event, error)
	// Backup writes a copy of the whole database, as it is at one moment.
	Backup(w io.Writer) error
	// Changed is signalled after every successful change of desired state.
	Changed() <-chan struct{}
	// Watch returns a channel closed at the next change of any state; any
	// number of goroutines may watch.
	Watch() <-chan struct{}
	Close() error
}

// Options sets what a store assigns to new tenants and how it makes secrets.
type Options struct {
	// NetworkPool is split into one /28 per tenant network.
	NetworkPool netip.Prefix
	Sealer      Sealer
}
