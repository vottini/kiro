package systems.untangle.kiro

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.launch
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import kotlin.random.Random
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds


/** Maximum TTL assigned to newly created OGMs and data frames. */
const val MAX_TTL: UByte = 15u

/** Routing entry in the gateway table: the mesh node that announced an external ID and when. */
private data class GatewayEntry(val gatewayId: NodeId, val lastSeen: Instant, val intervalSecs: Int)

/**
 * Payload delivered to [KiroRouter.incomingGatewayData] collectors when a [Frame.DataFrame]
 * arrives addressed to an external node registered via [KiroRouter.addExternalId].
 */
data class GatewayDataMessage(val srcId: NodeId, val dstId: NodeId, val payload: ByteArray)

/**
 * Payload delivered to [KiroRouter.incomingMulticast] collectors when a
 * [Frame.MulticastFrame] is received and this node is a member of the target group.
 */
data class MulticastMessage(val srcId: NodeId, val groupId: GroupId, val payload: ByteArray)

/**
 * Core BATMAN (Better Approach To Mobile Ad-hoc Networking) mesh router,
 * implemented entirely at the application layer.
 *
 * ## Routing
 *
 * Each node periodically broadcasts OGMs (Originator Messages) on every [Link].
 * Neighbouring nodes relay these OGMs with a decremented TTL. By tracking which
 * neighbour delivered each originator's OGM with the highest remaining TTL, every
 * node builds a next-hop routing table ([neighborTable]) without ever computing
 * full paths. Data frames are forwarded hop-by-hop using this table.
 *
 * ## OGM relay with jitter suppression
 *
 * On a shared broadcast medium all nodes hear the same OGM simultaneously. Without
 * suppression, all N nodes would relay it, causing N−1 redundant transmissions that
 * waste precious band-limited capacity. To mitigate this:
 *
 *  1. On first hearing an OGM, each node waits a random jitter before relaying.
 *  2. During the jitter window, the node counts how many times it hears the same
 *     OGM (from other nodes' relays). This count is stored in [pendingOgmRelays].
 *  3. When the jitter timer fires, the relay probability is 1/hearingCount.
 *     The first node to act relays with 100% probability; subsequent nodes, having
 *     already heard one relay, have progressively lower probability. In a dense
 *     subnet the expected total relays converges to ~2 regardless of N.
 *
 * ## Multicast groups
 *
 * Members join by calling [joinGroup] directly (membership is managed at the
 * application layer). Each member begins sending periodic [Frame.BeaconFrame]s
 * toward the group roots. Relay nodes record both legs of each beacon's path in
 * [multicastTree], building a spanning tree. Any group member can then call
 * [sendMulticast] to reach all members via tree-based forwarding rather than
 * network-wide flooding.
 *
 * ## Gateway multicast forwarding
 *
 * A gateway node (one with registered external IDs via [addExternalId]) can bridge
 * mesh multicasts to external peers without joining the group itself. When beacons
 * arrive at a gateway node and their [Frame.BeaconFrame.activeRoot] is either an
 * external ID or the gateway's own [selfId], the group is added to [externalRootGroups].
 * Subsequent multicast frames for that group are emitted on [incomingGatewayMulticast]
 * in addition to (or instead of) [incomingMulticast], so the application can forward
 * them to the appropriate external interface.
 *
 * The [roots] list passed to [joinGroup] should rank candidates by ownership priority:
 * the actual group owner (often an external node) first, so [resolveActiveRoot] picks
 * it over lower-ID mesh nodes. External IDs are preferred over mesh candidates
 * regardless of their position in the list once they are reachable.
 *
 * ## Concurrency model
 *
 * All per-link loops (receive, OGM emit, TX drain) are launched as coroutines
 * within the [CoroutineScope] passed to [start]. State shared across coroutines
 * ([neighborTable], [pendingOgmRelays], [multicastTree]) uses [ConcurrentHashMap]
 * and [AtomicInteger] to avoid explicit locking.
 *
 */
class KiroRouter {

    var selfId: NodeId = 0u
        private set
    var txQueue: TxQueue = TxQueue()
        private set
    var staleThreshold: Duration = 90.seconds
        private set
    var neighborPurgeMultiplier: Int = 3
        private set
    var gatewayIntervalMultiplier: Int = 5
        private set

    /** Live set of active links. Returns a snapshot; safe to call from any thread. */
    val links: List<Link> get() = linksMap.values.toList()

    private var linksMap = ConcurrentHashMap<String, Link>()

    /** Per-link SupervisorJob: cancelling one stops only that link's three coroutines. */
    private var linkJobs = ConcurrentHashMap<String, Job>()
    // --- Unicast routing state ---

    /** Next-hop routing table: originator NodeId → best known route entry. */
    private var neighborTable = ConcurrentHashMap<NodeId, NeighborEntry>()

    /** Deduplicates OGMs so each (originator, seq) is processed and relayed at most once. */
    private var seenOgms = SeenWindowCache()

    /** Global OGM sequence counter shared across all links on this node. */
    private var ogmSeq = AtomicInteger(0)

    /**
     * Tracks how many times each pending OGM relay has been heard during its jitter window.
     * Key: (originatorId, seqNum). Value: hearing count (starts at 1 on first receipt).
     * Entries are created when the first copy of an OGM arrives and removed when
     * the jitter timer fires and the relay decision is made.
     */
    private var pendingOgmRelays = ConcurrentHashMap<Pair<NodeId, UShort>, AtomicInteger>()

    /**
     * Tracks the last time an OGM from each originator was relayed on each outgoing link.
     * Key: (originatorId, linkId). Used to rate-limit relays to at most once per
     * [Link.ogmInterval] per outgoing link, preventing fast-link OGM floods on slow links.
     */
    private var lastOgmRelayTime = ConcurrentHashMap<Pair<NodeId, String>, Instant>()

    // --- Multicast state ---

    /** Spanning tree of links per group, built from beacon relay observations. */
    private var multicastTree = MulticastTree()

    /** Deduplicates multicast frames so each (srcId, seqNum) is delivered/relayed once. */
    private var seenMulticasts = SeenWindowCache()

    /** Per-node multicast sequence counter for frames originated by this node. */
    private var multicastSeq = AtomicInteger(0)

    // --- Flood state ---

    /** Deduplicates flood frames so each (srcId, seqNum) is delivered/relayed once. */
    private var seenFloods = SeenWindowCache()

    /** Per-node flood sequence counter for frames originated by this node. */
    private var floodSeq = AtomicInteger(0)

    /** Hearing counts during the jitter window for flood frames, separate from OGM relay counters. */
    private var pendingFloodRelays = ConcurrentHashMap<Pair<NodeId, UShort>, AtomicInteger>()

    // --- Gateway state ---

    /** External NodeIds that this node announces as reachable through itself. */
    private var externalIds = ConcurrentHashMap.newKeySet<NodeId>()

    /** Per-node sequence counter for gateway announcement frames. */
    private var gatewaySeq = AtomicInteger(0)

    /** Deduplicates gateway frames so each (srcId, seqNum) is processed and relayed at most once. */
    private var seenGateway = SeenWindowCache()

    /**
     * Tracks the last time a gateway announcement from each originator was relayed on each
     * outgoing link. Used for the same per-link rate limiting as OGM relays.
     */
    private var lastGatewayRelayTime = ConcurrentHashMap<Pair<NodeId, String>, Instant>()

    /** Per-originator relay counters during the jitter window for gateway frames. */
    private var pendingGatewayRelays = ConcurrentHashMap<Pair<NodeId, UShort>, AtomicInteger>()

    /**
     * Maps each known external NodeId to the mesh node that announced it.
     * Updated whenever a [Frame.GatewayFrame] is received.
     */
    private var gatewayTable = ConcurrentHashMap<NodeId, GatewayEntry>()

    /**
     * Groups for which this node acts as a gateway termination point, populated in
     * [handleBeacon] under two conditions:
     *  1. [Frame.BeaconFrame.activeRoot] is in [externalIds] — the group root is a node
     *     directly connected to this gateway via an external interface.
     *  2. [Frame.BeaconFrame.activeRoot] == [selfId] and [externalIds] is non-empty —
     *     this node is elected as the group root and has external peers to forward to.
     * Membership in this set causes [handleMulticast] to emit on [incomingGatewayMulticast].
     */
    private var externalRootGroups = ConcurrentHashMap.newKeySet<GroupId>()

    private val _gatewayRoutes = MutableStateFlow<Map<NodeId, NodeId>>(emptyMap())
    /**
     * Live view of the gateway table: external NodeId → gateway mesh NodeId.
     * Emits a new snapshot whenever an entry is added or evicted.
     */
    val gatewayRoutes: StateFlow<Map<NodeId, NodeId>> = _gatewayRoutes.asStateFlow()

    // --- Group membership ---

    /** Set of [GroupId]s this node belongs to. */
    private var localGroups = ConcurrentHashMap.newKeySet<GroupId>()

    /**
     * Ordered root candidates per group, stored when this node joins a group.
     * [beaconLoop] sends beacons toward the first root that has a known route in
     * [neighborTable].
     */
    private var groupRoots = ConcurrentHashMap<GroupId, List<NodeId>>()

    // --- Public flows ---

    private val _incomingData = MutableSharedFlow<Pair<NodeId, ByteArray>>(extraBufferCapacity = 64)
    /** Emits (srcId, payload) whenever a unicast [Frame.DataFrame] addressed to this node arrives. */
    val incomingData: SharedFlow<Pair<NodeId, ByteArray>> = _incomingData

    private val _incomingMulticast = MutableSharedFlow<MulticastMessage>(extraBufferCapacity = 64)
    /** Emits a [MulticastMessage] whenever a group multicast arrives and this node is a member. */
    val incomingMulticast: SharedFlow<MulticastMessage> = _incomingMulticast

    private val _incomingFlood = MutableSharedFlow<Pair<NodeId, ByteArray>>(extraBufferCapacity = 64)
    /** Emits (srcId, payload) whenever a [Frame.FloodFrame] reaches this node. */
    val incomingFlood: SharedFlow<Pair<NodeId, ByteArray>> = _incomingFlood

    private val _incomingGatewayData = MutableSharedFlow<GatewayDataMessage>(extraBufferCapacity = 64)
    /**
     * Emits a [GatewayDataMessage] whenever a unicast [Frame.DataFrame] arrives addressed to
     * an external node registered via [addExternalId]. The [GatewayDataMessage.dstId] identifies
     * which external node the frame was destined for, so the application can dispatch it
     * to the correct downstream interface.
     */
    val incomingGatewayData: SharedFlow<GatewayDataMessage> = _incomingGatewayData

    private val _incomingGatewayMulticast = MutableSharedFlow<MulticastMessage>(extraBufferCapacity = 64)
    /**
     * Emits a [MulticastMessage] whenever a [Frame.MulticastFrame] arrives for a group in
     * [externalRootGroups]. This covers two topologies:
     *
     *  - **External root**: the group owner is a node connected to this gateway via an
     *    external interface ([addExternalId]). Beacons from downstream mesh members carry
     *    that external node as [Frame.BeaconFrame.activeRoot], and this gateway is the
     *    natural termination point of the spanning tree.
     *
     *  - **Self as root**: this node is elected as the group root (lowest-priority mesh
     *    candidate after external IDs) and has external peers. Downstream beacons carry
     *    [selfId] as [Frame.BeaconFrame.activeRoot].
     *
     * This node does not need to have called [joinGroup]; gateway delivery is driven
     * entirely by beacon observations. If the node IS also a group member, both
     * [incomingMulticast] and [incomingGatewayMulticast] fire for the same frame.
     * The application should forward the payload to the appropriate external interface.
     */
    val incomingGatewayMulticast: SharedFlow<MulticastMessage> = _incomingGatewayMulticast

    private val _routes = MutableStateFlow<Map<NodeId, NeighborEntry>>(emptyMap())
    /**
     * Live view of the routing table. Emits a new snapshot whenever a route is added,
     * updated, or evicted. [value] gives the current snapshot without subscribing.
     *
     * The flow is reset to an empty map on each [start] call so collectors see a clean
     * slate after a restart without needing to resubscribe.
     */
    val routes: StateFlow<Map<NodeId, NeighborEntry>> = _routes.asStateFlow()

    private var scope: CoroutineScope? = null

    @Volatile private var silent = false

    // -------------------------------------------------------------------------
    // Lifecycle
    // -------------------------------------------------------------------------

    /**
     * Configures and starts the router. Safe to call again after [stop] — all
     * internal state is reset so the node starts fresh with no stale routes or groups.
     *
     * @param scope Parent scope whose cancellation also stops the router.
     * @param selfId This node's unique identifier within the mesh.
     * @param links Initial radio interfaces. More can be added later with [addLink];
     *   individual links can be removed with [removeLink].
     * @param txQueue Central transmit queue; injectable for testing.
     * @param staleThreshold How long without a beacon refresh before a multicast tree
     *   branch is considered dead and evicted. Should be at least 3× the beacon interval.
     * @param neighborPurgeMultiplier How many missed OGM cycles before a neighbour table
     *   entry is considered unreachable and removed.
     */
    fun start(
        scope: CoroutineScope,
        selfId: NodeId,
        links: List<Link>,
        txQueue: TxQueue = TxQueue(),
        staleThreshold: Duration = 90.seconds,
        neighborPurgeMultiplier: Int = 3,
        gatewayIntervalMultiplier: Int = 5
    ) {
        stop()  // cancel any previous run before reconfiguring

        this.selfId                    = selfId
        this.txQueue                   = txQueue
        this.staleThreshold            = staleThreshold
        this.neighborPurgeMultiplier   = neighborPurgeMultiplier
        this.gatewayIntervalMultiplier = gatewayIntervalMultiplier
        this.silent                    = false

        _routes.value          = emptyMap()
        _gatewayRoutes.value   = emptyMap()
        neighborTable          = ConcurrentHashMap()
        seenOgms               = SeenWindowCache()
        ogmSeq                 = AtomicInteger(0)
        pendingOgmRelays       = ConcurrentHashMap()
        lastOgmRelayTime       = ConcurrentHashMap()
        multicastTree          = MulticastTree()
        seenMulticasts         = SeenWindowCache()
        multicastSeq           = AtomicInteger(0)
        seenFloods             = SeenWindowCache()
        floodSeq               = AtomicInteger(0)
        pendingFloodRelays     = ConcurrentHashMap()
        externalIds            = ConcurrentHashMap.newKeySet()
        gatewaySeq             = AtomicInteger(0)
        seenGateway            = SeenWindowCache()
        lastGatewayRelayTime   = ConcurrentHashMap()
        pendingGatewayRelays   = ConcurrentHashMap()
        gatewayTable           = ConcurrentHashMap()
        externalRootGroups     = ConcurrentHashMap.newKeySet()
        localGroups            = ConcurrentHashMap.newKeySet()
        groupRoots             = ConcurrentHashMap()
        linksMap               = ConcurrentHashMap()
        linkJobs               = ConcurrentHashMap()

        val job = Job(scope.coroutineContext[Job])
        val routerScope = CoroutineScope(scope.coroutineContext + job)
        this.scope = routerScope

        links.forEach { startLink(it) }
        routerScope.launch { staleEvictionLoop() }      // prunes dead multicast tree branches
        routerScope.launch { neighborPurgeLoop() }      // evicts unreachable neighbour table entries
    }

    /**
     * Adds [link] to the running router and immediately starts its receive, OGM,
     * and TX coroutines. Safe to call while the router is running. Has no effect
     * if a link with the same [Link.id] is already registered (the existing link
     * and its coroutines are left unchanged).
     *
     * Does nothing if the router has not been started.
     */
    fun addLink(link: Link) {
        if (linksMap.putIfAbsent(link.id, link) == null) startLink(link)
    }

    /**
     * Removes the link with [linkId] from the running router.
     *
     * The link's three coroutines (receive, OGM, TX) are cancelled immediately.
     * Any routing table entries that were learned via this link are also evicted
     * right away rather than waiting for the normal purge timeout, so the router
     * does not keep forwarding traffic down a dead interface.
     *
     * Returns `true` if the link existed and was removed, `false` if not found.
     * Does nothing if the router has not been started.
     */
    fun removeLink(linkId: String): Boolean {
        val link = linksMap.remove(linkId) ?: return false
        linkJobs.remove(linkId)?.cancel()
        link.stop()
        val removed = neighborTable.entries.removeIf { (_, e) -> e.link.id == linkId }
        if (removed) _routes.value = neighborTable.toMap()
        return true
    }

    /** Launches the three per-link coroutines under their own [SupervisorJob] and starts the link. */
    private fun startLink(link: Link) {
        val s = scope ?: return
        linksMap[link.id] = link
        val job = SupervisorJob(s.coroutineContext[Job])
        linkJobs[link.id] = job
        val linkScope = CoroutineScope(s.coroutineContext + job)
        link.start(linkScope)
        linkScope.launch { receiveLoop(link) }
        linkScope.launch { ogmLoop(link) }
        linkScope.launch { gatewayLoop(link) }
        linkScope.launch { txLoop(link) }
    }

    /**
     * Cancels all protocol loops, stops all links, and resets the router to an idle state.
     * The [incomingData] and [incomingMulticast] flows remain valid; collectors
     * do not need to resubscribe before the next [start] call.
     */
    fun stop() {
        scope?.coroutineContext?.get(Job)?.cancel()
        scope = null
        linksMap.values.forEach { it.stop() }
    }

    // -------------------------------------------------------------------------
    // Public API — Unicast
    // -------------------------------------------------------------------------

    /**
     * Sends [payload] to [dstId] via the best known next-hop route.
     * Silently drops the frame if no route to [dstId] exists yet.
     *
     * @param srcOverride If non-null, stamps this ID as the frame's originator instead of
     *   [selfId]. Use this when a gateway is forwarding a message on behalf of an external
     *   node so that the mesh recipient sees the real author rather than the gateway.
     */
    suspend fun send(dstId: NodeId, payload: ByteArray, srcOverride: NodeId? = null) {
        if (silent) return
        val effectiveSrc = srcOverride ?: selfId
        if (dstId in externalIds) {
            _incomingGatewayData.tryEmit(GatewayDataMessage(effectiveSrc, dstId, payload))
        }
        val route = resolveRouteId(dstId)?.let { neighborTable[it] } ?: return
        val frame = Frame.DataFrame(
            nextHop = route.nextHop,
            srcId   = effectiveSrc,
            dstId   = dstId,
            ttl     = MAX_TTL,
            payload = payload
        )
        txQueue.enqueue(TxEntry(encode(frame), setOf(route.link), PacketFlavor.DATA))
    }

    // -------------------------------------------------------------------------
    // Public API — Group membership
    // -------------------------------------------------------------------------

    /**
     * Registers this node as a member of [gid] and starts the beacon loop that
     * maintains this node's branch in the multicast spanning tree.
     *
     * [roots] is stored in [groupRoots] and consulted by [beaconLoop] via
     * [resolveActiveRoot]: the first reachable root becomes the
     * [Frame.BeaconFrame.activeRoot], keeping the tree alive. External IDs (registered
     * via [addExternalId]) are checked before mesh candidates regardless of list order,
     * so callers should rank [roots] by ownership priority — the group owner first —
     * and let the external-ID preference handle gateway topologies automatically.
     * If [roots] is empty there is no destination to beacon toward and no loop is launched.
     *
     * [beaconInterval] controls how often beacons are sent. It should be shorter
     * than [staleThreshold] (default: staleThreshold/3) so the tree branch does
     * not expire between refreshes. Slower links may warrant longer intervals.
     */
    fun joinGroup(
        gid: GroupId,
        roots: List<NodeId> = emptyList(),
        beaconInterval: Duration = staleThreshold / 3
    ) {
        localGroups.add(gid)
        if (roots.isNotEmpty()) groupRoots[gid] = roots
        // Launch beaconLoop for any node that has roots defined. Nodes that are
        // in the roots list themselves are handled naturally: resolveActiveRoot
        // skips selfId (no neighborTable entry for self), so the loop will only
        // beacon toward *other* reachable roots, not toward itself.
        if (roots.isNotEmpty()) {
            scope?.launch { beaconLoop(gid, beaconInterval) }
        }
    }

    /**
     * Removes this node from group [gid].
     *
     * The beacon loop for [gid] exits on its next iteration (it checks [localGroups]
     * each cycle), so the upstream branch naturally expires on other nodes within
     * one [staleThreshold] period without requiring any explicit leave message.
     * The local tree state is cleared immediately so this node stops relaying
     * multicasts for the group right away.
     *
     * Returns `true` if this node was a member, `false` if it was not.
     */
    fun leaveGroup(gid: GroupId): Boolean {
        val wasMember = localGroups.remove(gid)
        if (!wasMember) return false
        groupRoots.remove(gid)
        // Tree state is NOT cleared here: if this node sits between remaining members,
        // their beacons still flow through it and handleBeacon keeps the relay entries
        // fresh. Stale entries are pruned naturally by staleEvictionLoop once beacons stop.
        return true
    }

    // -------------------------------------------------------------------------
    // Public API — Gateway
    // -------------------------------------------------------------------------

    /**
     * Registers [nodeId] as an external node reachable through this mesh node.
     * The router will begin announcing [nodeId] to the mesh in [Frame.GatewayFrame]s
     * on the next gateway loop tick for each link.
     */
    fun addExternalId(nodeId: NodeId) {
        externalIds.add(nodeId)
    }

    /**
     * Removes [nodeId] from the set of advertised external nodes.
     * The announcement will stop on the next gateway loop tick; remote nodes will
     * evict the entry after their purge timeout.
     *
     * Returns `true` if [nodeId] was registered, `false` if it was not.
     */
    fun removeExternalId(nodeId: NodeId): Boolean = externalIds.remove(nodeId)

    // -------------------------------------------------------------------------
    // Public API — Multicast
    // -------------------------------------------------------------------------

    /**
     * Sends [payload] to all members of group [gid] via the multicast spanning tree.
     *
     * The frame is pre-marked in [seenMulticasts] using [srcOverride] (or [selfId] if
     * null) to suppress echo re-delivery when the broadcast bounces back from the tree.
     * Silently drops if this node has no registered tree links for [gid] yet
     * (i.e. no beacons have been received, so the tree is not yet built).
     *
     * @param srcOverride If non-null, stamps this ID as the frame's originator instead of
     *   [selfId]. Use this when a gateway is forwarding a multicast on behalf of an external
     *   node so that mesh recipients see the real author. The echo suppression key is set to
     *   [srcOverride] so that the broadcast echo is correctly dropped on return.
     */
    suspend fun sendMulticast(gid: GroupId, payload: ByteArray, srcOverride: NodeId? = null) {
        if (silent) return
        val effectiveSrc = srcOverride ?: selfId
        val seq = multicastSeq.getAndIncrement().toUShort()
        seenMulticasts.markIfNew(effectiveSrc, seq)
        val frame = Frame.MulticastFrame(effectiveSrc, gid, seq, MAX_TTL, payload)
        multicastTree.allLinksFor(gid).forEach { link ->
            txQueue.enqueue(TxEntry(encode(frame), setOf(link), PacketFlavor.MULTICAST))
        }
    }

    // -------------------------------------------------------------------------
    // Public API — Flood
    // -------------------------------------------------------------------------

    /**
     * Sends [payload] to every reachable node in the mesh without requiring group
     * membership or a spanning tree. The frame is relayed by every intermediate node
     * on all links except the one it arrived on. Relay suppression (identical to OGM
     * jitter) limits redundant transmissions in dense networks.
     *
     * Suitable for distress signals or any message that must reach all nodes.
     */
    suspend fun flood(payload: ByteArray, respectSilent: Boolean = false) {
        if (respectSilent && silent) return
        val seq = floodSeq.getAndIncrement().toUShort()
        seenFloods.markIfNew(selfId, seq)
        val frame = Frame.FloodFrame(selfId, seq, MAX_TTL, payload)
        linksMap.values.forEach { link ->
            txQueue.enqueue(TxEntry(encode(frame), setOf(link), PacketFlavor.FLOOD))
        }
    }

    // -------------------------------------------------------------------------
    // Public API — Radio silence
    // -------------------------------------------------------------------------

    /**
     * Completely shuts down the node's radio presence. While silent:
     *  - No OGMs or beacons are emitted, so the node disappears from neighbours'
     *    routing tables after their purge timeout.
     *  - Received frames are still decoded and the local routing table is still
     *    updated, but no frame is ever relayed or forwarded — the node does not
     *    participate in the mesh as a transit hop.
     *  - [send] and [sendMulticast] calls are silently dropped.
     *
     * Call [unsilence] to resume. The node re-announces itself within one OGM cycle.
     */
    fun silence() { silent = true }

    /**
     * Resumes full participation after [silence]. OGM and beacon loops are already
     * running at their scheduled interval, so the node re-announces itself and
     * resumes relaying within one OGM cycle.
     */
    fun unsilence() { silent = false }

    // -------------------------------------------------------------------------
    // Internal loops
    // -------------------------------------------------------------------------

    /**
     * Emits this node's OGM on [link] every [Link.ogmInterval].
     * Each emission uses the next value from [ogmSeq], which is shared across all
     * links so that sequence numbers are globally unique per originator regardless
     * of which link the OGM went out on.
     */
    private suspend fun ogmLoop(link: Link) {
        val tier         = link.bandwidthTier
        val intervalSecs = link.ogmInterval.inWholeSeconds.coerceIn(0L, 255L).toUByte()
        while (true) {
            if (!silent) {
                val seq = ogmSeq.getAndIncrement().toUShort()
                txQueue.enqueue(TxEntry(
                    frame         = encode(Frame.OgmFrame(Ogm(selfId, selfId, seq, MAX_TTL, tier, intervalSecs))),
                    eligibleLinks = setOf(link),
                    flavor        = PacketFlavor.OGM
                ))
            }
            val jitterMs = link.ogmInterval.inWholeMilliseconds / 10
            delay(link.ogmInterval.inWholeMilliseconds + Random.nextLong(-jitterMs, jitterMs))
        }
    }

    /**
     * Emits a [Frame.GatewayFrame] on [link] every [gatewayIntervalMultiplier] × [Link.ogmInterval].
     * Skips emission when [externalIds] is empty or the node is [silent].
     */
    private suspend fun gatewayLoop(link: Link) {
        val intervalSecs = link.ogmInterval.inWholeSeconds.coerceIn(0L, 255L).toUByte()
        val cadence      = link.ogmInterval * gatewayIntervalMultiplier
        while (true) {
            val ids = externalIds.toList()
            if (ids.isNotEmpty() && !silent) {
                val seq = gatewaySeq.getAndIncrement().toUShort()
                seenGateway.markIfNew(selfId, seq)
                txQueue.enqueue(TxEntry(
                    frame         = encode(Frame.GatewayFrame(selfId, seq, MAX_TTL, intervalSecs, ids)),
                    eligibleLinks = setOf(link),
                    flavor        = PacketFlavor.GATEWAY
                ))
            }
            val jitterMs = cadence.inWholeMilliseconds / 10
            delay(cadence.inWholeMilliseconds + Random.nextLong(-jitterMs, jitterMs))
        }
    }

    /**
     * Pulls frames from [txQueue] for [link] and hands them to [Link.broadcast].
     * Suspends while the queue has no frames for this link, so the coroutine
     * consumes no CPU when the link is idle. The link is effectively "busy" for
     * the duration of each [Link.broadcast] call, which provides natural backpressure.
     */
    private suspend fun txLoop(link: Link) {
        while (true) {
            val entry = txQueue.pollFor(link)
            link.broadcast(entry.frame)
        }
    }

    /**
     * Sends a [Frame.BeaconFrame] toward the current active root every [beaconInterval].
     * Relay nodes that forward this beacon record both legs of the path in
     * [MulticastTree], building this node's branch of the spanning tree.
     *
     * The active root is resolved by [resolveActiveRoot]: the first root with a
     * known route becomes the [Frame.BeaconFrame.activeRoot]. If no candidate is
     * reachable the loop waits one [beaconInterval] and retries.
     * The loop exits cleanly when [gid] is removed from [localGroups].
     *
     * ## Leaf suppression
     *
     * A node that is already relaying beacons from downstream members does not need
     * to originate its own beacon: the relayed beacons already keep the upstream
     * path alive and register this node's links in the tree. The node suppresses
     * its own beacon for any tick where [MulticastTree.hasActiveDownstream] returns
     * true, making it a transparent relay rather than an independent beacon source.
     * If all downstream members go silent and their branches are evicted, this node
     * becomes a leaf again and resumes beaconing on the next tick.
     */
    private suspend fun beaconLoop(gid: GroupId, beaconInterval: Duration) {
        while (gid in localGroups) {
            if (multicastTree.hasActiveDownstream(gid, beaconInterval * 2)) {
                delay(beaconInterval)
                continue
            }
            val activeRoot = resolveActiveRoot(gid)
            if (activeRoot == null) { delay(1.seconds); continue }
            val route = resolveRouteId(activeRoot)?.let { neighborTable[it] }
            if (route == null) { delay(1.seconds); continue }
            multicastTree.registerUpstream(gid, route.link)
            if (!silent) {
                txQueue.enqueue(TxEntry(
                    frame         = encode(Frame.BeaconFrame(route.nextHop, selfId, gid, activeRoot)),
                    eligibleLinks = setOf(route.link),
                    flavor        = PacketFlavor.BEACON
                ))
            }
            delay(beaconInterval)
        }
    }

    /**
     * Returns the first reachable root candidate for [gid].
     *
     * Checks [externalIds] first so that directly-connected external nodes are always
     * preferred over mesh nodes, regardless of their position in the candidates list.
     * This ensures that when the group owner is an external node and [roots] is ranked
     * by ownership priority, the owner wins the election even if lower-ID mesh nodes
     * appear later in the list and happen to become reachable first.
     *
     * Returns `null` if no candidates are registered or none is currently reachable.
     */
    private fun resolveActiveRoot(gid: GroupId): NodeId? {
        val candidates = groupRoots[gid] ?: return null
        return candidates.firstOrNull { it in externalIds || neighborTable[it] != null || gatewayTable[it] != null }
    }

    /** Returns the mesh NodeId to route toward for [id]: itself if a mesh node, the gateway if external. */
    private fun resolveRouteId(id: NodeId): NodeId? =
        if (neighborTable.containsKey(id)) id else gatewayTable[id]?.gatewayId

    /**
     * Periodically removes unreachable entries from [neighborTable].
     *
     * Each entry carries the [Link] it was learned on. An entry is considered stale
     * when no OGM from that originator has been seen for more than
     * [neighborPurgeMultiplier] × [Link.ogmInterval] — i.e. the node missed that
     * many consecutive heartbeat cycles on its best-path link.
     *
     * The loop runs at the interval of the fastest link so that entries for nodes
     * reachable via quick links are evicted promptly. [ConcurrentHashMap.entries.removeIf]
     * is thread-safe and does not require external locking.
     */
    private suspend fun neighborPurgeLoop() {
        while (true) {
            delay(3.seconds)
            val now = Instant.now()

            val staleNeighbors = neighborTable.filter { (_, entry) ->
                val intervalMs = if (entry.originatorIntervalSecs > 0u)
                    entry.originatorIntervalSecs.toLong() * 1000L
                else
                    entry.link.ogmInterval.inWholeMilliseconds
                entry.lastSeen.plusMillis(intervalMs * neighborPurgeMultiplier).isBefore(now)
            }
            staleNeighbors.forEach { (id, _) -> neighborTable.remove(id) }
            if (staleNeighbors.isNotEmpty()) _routes.value = neighborTable.toMap()

            val staleGateways = gatewayTable.filter { (_, entry) ->
                val intervalMs = entry.intervalSecs.toLong() * 1000L
                entry.lastSeen.plusMillis(intervalMs * gatewayIntervalMultiplier * neighborPurgeMultiplier).isBefore(now)
            }
            staleGateways.forEach { (extId, _) -> gatewayTable.remove(extId) }
            if (staleGateways.isNotEmpty()) _gatewayRoutes.value = gatewayTable.mapValues { it.value.gatewayId }
        }
    }

    /**
     * Periodically removes stale entries from [multicastTree].
     * Runs every [staleThreshold]/3 to ensure entries expire within one threshold
     * period of the last refresh. A member that disconnects or leaves the group
     * stops sending beacons; after [staleThreshold] time its tree branch is pruned.
     */
    private suspend fun staleEvictionLoop() {
        while (true) {
            delay(staleThreshold / 3)
            multicastTree.evictStale(staleThreshold)
        }
    }

    // -------------------------------------------------------------------------
    // Frame dispatch
    // -------------------------------------------------------------------------

    /**
     * Collects raw bytes from [link], decodes each into a [Frame], and dispatches
     * to the appropriate handler. Unknown or malformed frames are silently dropped.
     */
    private suspend fun receiveLoop(link: Link) {
        link.frames.collect { raw ->
            when (val frame = decode(raw)) {
                is Frame.OgmFrame       -> handleOgm(frame.ogm, link)
                is Frame.DataFrame      -> handleData(frame)
                is Frame.BeaconFrame    -> handleBeacon(frame, link)
                is Frame.MulticastFrame -> handleMulticast(frame, link)
                is Frame.FloodFrame     -> handleFlood(frame, link)
                is Frame.GatewayFrame   -> handleGateway(frame, link)
                null                    -> Unit  // malformed or unknown type
            }
        }
    }

    // -------------------------------------------------------------------------
    // Frame handlers
    // -------------------------------------------------------------------------

    /**
     * Processes a received OGM with jitter-based relay suppression and per-link rate limiting.
     *
     * Flow:
     *  1. Drop our own OGMs (echoed back by other nodes).
     *  2. Atomically increment the hearing count for this (originator, seq) pair.
     *     Only the first coroutine to hear the OGM (count == 1) proceeds; the
     *     rest return early after bumping the count, which influences the relay
     *     probability when the jitter timer fires.
     *  3. Gate on [seenOgms] to handle the rare race where two coroutines both
     *     see count == 1 (shouldn't happen with computeIfAbsent but defensive).
     *  4. Update the neighbour table if this is the best route seen for this originator.
     *  5. Schedule a relay after a random jitter window. When the timer fires,
     *     read the final hearing count and relay with probability 1/count.
     *     This ensures that in a dense subnet (where all nodes hear the OGM and
     *     relay it), only ~1/count of them actually transmit, saving bandwidth.
     *  6. Relay is suppressed on the incoming [link] to avoid echoing back to the
     *     sender (waste) and to nodes that already heard the original.
     *  7. Before enqueuing on each outgoing link, a rate-limit check ([lastOgmRelayTime])
     *     ensures OGMs from the same originator are not relayed onto that link more
     *     often than once per [Link.ogmInterval]. This prevents a fast upstream link
     *     from flooding a slower outgoing link with relayed OGMs at the fast link's
     *     origination rate rather than the slow link's own cadence.
     */
    private suspend fun handleOgm(ogm: Ogm, link: Link) {
        if (ogm.originatorId == selfId) return
        val key = ogm.originatorId to ogm.seqNum
        // computeIfAbsent is atomic in ConcurrentHashMap: only one coroutine creates the counter.
        val counter = pendingOgmRelays.computeIfAbsent(key) { AtomicInteger(0) }
        val hearingCount = counter.incrementAndGet()

        // Every node on a shared medium must update its routing table when it hears an OGM.
        // Relay suppression (below) reduces redundant retransmissions but must not block this,
        // or nodes that lose the hearingCount==1 race would never refresh their entries.
        updateNeighborTable(ogm, link)

        // Only the first hearer schedules the relay; subsequent hearers just bump the count.
        if (hearingCount > 1) return

        // Defensive gate: seenOgms catches the rare case where the entry was already processed.
        if (!seenOgms.markIfNew(ogm.originatorId, ogm.seqNum)) {
            pendingOgmRelays.remove(key)
            return
        }

        if (ogm.ttl <= 1u) {
            // TTL exhausted — do not relay, but do update the routing table.
            pendingOgmRelays.remove(key)
            return
        }

        // Common relay fields: sender and TTL are the same for all outgoing links.
        // minBandwidthTier varies per outgoing link — each link stamps its own tier
        // as the new bottleneck minimum.
        val relayBase = ogm.copy(senderId = selfId, ttl = (ogm.ttl - 1u).toUByte())

        // Jitter window: a random fraction of the incoming link's OGM interval.
        // Dividing by a random value in [8, 11] gives roughly 9–12.5% of the interval,
        // which is long enough for neighbouring nodes' relays to arrive and increment
        // the hearing count, but short relative to the OGM interval itself.
        val jitterMs = link.ogmInterval.inWholeMilliseconds / (8L + Random.nextLong(0L, 4L))

        scope?.launch {
            delay(jitterMs)
            // Read and remove the counter atomically; default to 1 if already removed.
            val finalCount = pendingOgmRelays.remove(key)?.get() ?: 1
            if (!silent && shouldRelay(finalCount)) {
                // Relay on all links except the one the OGM arrived on.
                // Skipping the incoming link avoids pointless retransmission back
                // toward the sender and halves bandwidth use in sparse chains.
                linksMap.values.filter { it.id != link.id }.forEach { outLink ->
                    // Rate-limit only applies to slow links (interval ≥ 1 s). Sub-second links
                    // are fast enough that relay timing is already bounded by jitter; applying
                    // the limiter there would risk stalling convergence on boundary-condition arrivals.
                    val intervalMs = outLink.ogmInterval.inWholeMilliseconds
                    val allowed = if (intervalMs < 1000L) {
                        true
                    } else {
                        val rateKey = ogm.originatorId to outLink.id
                        val now = Instant.now()
                        val lastMs = lastOgmRelayTime[rateKey]?.toEpochMilli() ?: 0L
                        (now.toEpochMilli() - lastMs >= intervalMs).also { pass ->
                            if (pass) lastOgmRelayTime[rateKey] = now
                        }
                    }
                    if (allowed) {
                        val outIntervalSecs = outLink.ogmInterval.inWholeSeconds.coerceIn(0L, 255L).toUByte()
                        val relay = relayBase.copy(
                            minBandwidthTier = minOf(ogm.minBandwidthTier, outLink.bandwidthTier),
                            ogmIntervalSecs  = maxOf(ogm.ogmIntervalSecs, outIntervalSecs),
                        )
                        txQueue.enqueue(TxEntry(encode(Frame.OgmFrame(relay)), setOf(outLink), PacketFlavor.OGM))
                    }
                }
            }
        }
    }

    /**
     * Decides whether to relay an OGM based on how many copies were heard during
     * the jitter window. Probability = 1/[hearingCount]:
     *   count=1 → 100%  (only copy; must relay)
     *   count=2 → 50%   (one relay already sent; maybe a second for resilience)
     *   count=3 → 33%   (two relays sent; low chance of a third)
     *   count=N → 1/N   (decays naturally; expected total relays ≈ ln(N))
     */
    private fun shouldRelay(hearingCount: Int): Boolean =
        Random.nextFloat() < 1.0f / hearingCount

    /**
     * Updates [neighborTable] when an OGM from [ogm.originatorId] is received.
     *
     * Three cases:
     *
     *  1. **Better or equal path**: primary metric is [Ogm.minBandwidthTier] (wider
     *     bottleneck wins); TTL is a tiebreaker when tiers are equal (fewer hops wins).
     *     Replace the entry. Equal-quality OGMs keep re-electing the same next hop each
     *     cycle, so [lastSeen] is refreshed and the entry never goes stale.
     *
     *  2. **Worse path, same next hop and link**: the originator is still reachable via
     *     the recorded next hop at temporarily degraded quality. Refresh [lastSeen] only
     *     to keep the entry alive; preserve the better recorded metric.
     *
     *     This applies when OGMs from the same next hop arrive with varying tiers across
     *     OGM cycles (e.g. relay suppression happened to pick a slower intermediate hop
     *     in this round). The stored tier can therefore only increase, never decrease,
     *     for a given next-hop entry — it represents the best ever observed, not the
     *     instantaneous value. If the upstream relay path permanently degrades without
     *     the next hop disappearing, the stored tier will be stale-optimistic until the
     *     entry is evicted and reinstalled. This mirrors BATMAN's "keep the best" design
     *     and trades accuracy for noise resistance.
     *
     *  3. **Worse path, different next hop or link**: a lower-quality alternative exists
     *     but gives no evidence the current next hop is still forwarding. Leave unchanged.
     *     After [neighborPurgeMultiplier] × [Ogm.ogmIntervalSecs] of silence the entry
     *     expires and the alternative installs itself.
     */
    private fun updateNeighborTable(ogm: Ogm, link: Link) {
        neighborTable.compute(ogm.originatorId) { _, current ->
            val now = Instant.now()
            when {
                current == null
                || ogm.minBandwidthTier > current.minBandwidthTier
                || (ogm.minBandwidthTier == current.minBandwidthTier && ogm.ttl >= current.bestTtl) -> {
                    NeighborEntry(
                        nextHop                  = ogm.senderId,
                        link                     = link,
                        minBandwidthTier         = ogm.minBandwidthTier,
                        bestTtl                  = ogm.ttl,
                        lastSeq                  = ogm.seqNum,
                        lastSeen                 = now,
                        originatorIntervalSecs   = ogm.ogmIntervalSecs,
                    )
                }
                ogm.senderId == current.nextHop && link.id == current.link.id ->
                    current.copy(lastSeq = ogm.seqNum, lastSeen = now, originatorIntervalSecs = ogm.ogmIntervalSecs)
                else -> current
            }
        }
        _routes.value = neighborTable.toMap()
    }

    /**
     * Handles a unicast [Frame.DataFrame]:
     *  - Drops frames not addressed to this node ([nextHop] check).
     *  - Delivers to [incomingData] if this is the final destination.
     *  - Forwards to the next hop otherwise, decrementing TTL.
     *    Drops silently if no route is known or TTL has reached zero.
     */
    private suspend fun handleData(frame: Frame.DataFrame) {
        if (frame.nextHop != selfId) return
        if (frame.dstId == selfId) {
            _incomingData.tryEmit(frame.srcId to frame.payload)
            return
        }
        if (frame.dstId in externalIds) {
            _incomingGatewayData.tryEmit(GatewayDataMessage(frame.srcId, frame.dstId, frame.payload))
        }
        if (silent) return
        if (frame.ttl == 0u.toUByte()) return
        val route = resolveRouteId(frame.dstId)?.let { neighborTable[it] } ?: return
        txQueue.enqueue(TxEntry(
            frame         = encode(frame.copy(nextHop = route.nextHop, ttl = (frame.ttl - 1u).toUByte())),
            eligibleLinks = setOf(route.link),
            flavor        = PacketFlavor.DATA
        ))
    }

    /**
     * Handles a [Frame.BeaconFrame] travelling from a group member toward the active root.
     *
     *  - Drops frames not addressed to this node ([nextHop] check).
     *  - Registers the incoming link in [multicastTree] — this node is on the path
     *    between the beacon's source and the active root.
     *  - If [frame.activeRoot] is in [externalIds], this node is the gateway termination
     *    point: the group is marked in [externalRootGroups] and the beacon is not relayed.
     *  - If [frame.activeRoot] == [selfId] and this node has external peers, it is elected
     *    as the spanning-tree root and must forward multicasts to DC; the group is marked
     *    in [externalRootGroups] and the beacon is not relayed.
     *  - Otherwise, registers the outgoing link and forwards the beacon one hop closer
     *    to [frame.activeRoot], so the next relay can also record its two links.
     *
     * Using [frame.activeRoot] (rather than any GroupId-embedded field) allows the
     * spanning tree to be rooted at any designated root node, without any relay node
     * needing to know about the group's root list.
     */
    private suspend fun handleBeacon(frame: Frame.BeaconFrame, incomingLink: Link) {
        if (frame.nextHop != selfId) return
        multicastTree.registerDownstream(frame.groupId, incomingLink)

        if (frame.activeRoot in externalIds) {
            externalRootGroups.add(frame.groupId)
            return
        }
        if (frame.activeRoot == selfId) {
            if (externalIds.isNotEmpty()) externalRootGroups.add(frame.groupId)
            return
        }
        if (silent) return

        val route = resolveRouteId(frame.activeRoot)?.let { neighborTable[it] } ?: return
        multicastTree.registerUpstream(frame.groupId, route.link)
        txQueue.enqueue(TxEntry(
            frame         = encode(frame.copy(nextHop = route.nextHop)),
            eligibleLinks = setOf(route.link),
            flavor        = PacketFlavor.BEACON
        ))
    }

    /**
     * Handles an incoming [Frame.MulticastFrame]:
     *  1. Deduplicates via [seenMulticasts] — drops if already seen.
     *  2. Delivers to [incomingMulticast] if this node is a member of the group.
     *  3. Delivers to [incomingGatewayMulticast] if the group is in [externalRootGroups],
     *     so the application can forward the payload to external peers. This fires
     *     independently of step 2 — both flows emit when the node is both a member
     *     and a gateway for the same group.
     *  4. Forwards on all other tree links for this group (excluding the incoming
     *     link to prevent echo), decrementing TTL. If [multicastTree] has no
     *     outgoing links for this group the frame is not forwarded (leaf node).
     */
    private suspend fun handleMulticast(frame: Frame.MulticastFrame, incomingLink: Link) {
        if (!seenMulticasts.markIfNew(frame.srcId, frame.seqNum)) return

        if (frame.groupId in localGroups) {
            _incomingMulticast.tryEmit(MulticastMessage(frame.srcId, frame.groupId, frame.payload))
        }

        if (frame.groupId in externalRootGroups) {
            _incomingGatewayMulticast.tryEmit(MulticastMessage(frame.srcId, frame.groupId, frame.payload))
        }

        if (silent) return
        if (frame.ttl == 0u.toUByte()) return

        val relayed = frame.copy(ttl = (frame.ttl - 1u).toUByte())
        val outLinks = multicastTree.linksFor(frame.groupId, except = incomingLink)
        outLinks.forEach { outLink ->
            txQueue.enqueue(TxEntry(encode(relayed), setOf(outLink), PacketFlavor.MULTICAST))
        }
    }

    /**
     * Handles an incoming [Frame.FloodFrame]:
     *  1. Deduplicates via [seenFloods] — drops if already seen.
     *  2. Delivers to [incomingFlood].
     *  3. Relays on all links except [incomingLink] using OGM-style jitter suppression:
     *     waits a random fraction of the link's OGM interval, then relays with
     *     probability 1/hearingCount so dense networks don't amplify transmissions.
     */
    private suspend fun handleFlood(frame: Frame.FloodFrame, incomingLink: Link) {
        if (frame.srcId == selfId) return

        val key = frame.srcId to frame.seqNum
        val counter = pendingFloodRelays.computeIfAbsent(key) { AtomicInteger(0) }
        val hearingCount = counter.incrementAndGet()

        if (!seenFloods.markIfNew(frame.srcId, frame.seqNum)) {
            pendingFloodRelays.remove(key)
            return
        }

        _incomingFlood.tryEmit(frame.srcId to frame.payload)

        if (frame.ttl == 0u.toUByte()) {
            pendingFloodRelays.remove(key)
            return
        }

        val relayed = frame.copy(ttl = (frame.ttl - 1u).toUByte())
        val jitterMs = incomingLink.ogmInterval.inWholeMilliseconds / (8L + Random.nextLong(0L, 4L))

        scope?.launch {
            delay(jitterMs)
            val finalCount = pendingFloodRelays.remove(key)?.get() ?: 1
            if (!silent && shouldRelay(finalCount)) {
                val outLinks = linksMap.values.filter { it.id != incomingLink.id }
                outLinks.forEach { outLink ->
                    txQueue.enqueue(TxEntry(encode(relayed), setOf(outLink), PacketFlavor.FLOOD))
                }
            }
        }
    }

    /**
     * Handles a [Frame.GatewayFrame] announcing external nodes reachable through [frame.srcId].
     *
     * Updates the local [gatewayTable] for each advertised external ID, then relays
     * using the same jitter+1/N suppression and per-link rate limiting as OGMs, so
     * the announcement naturally slows down when crossing from fast to slow links.
     */
    private suspend fun handleGateway(frame: Frame.GatewayFrame, incomingLink: Link) {
        if (frame.srcId == selfId) return
        val key     = frame.srcId to frame.seqNum
        val counter = pendingGatewayRelays.computeIfAbsent(key) { AtomicInteger(0) }
        val hearingCount = counter.incrementAndGet()

        val now = Instant.now()
        frame.externalIds.forEach { extId ->
            val isNew = !gatewayTable.containsKey(extId)
            gatewayTable[extId] = GatewayEntry(
                gatewayId    = frame.srcId,
                lastSeen     = now,
                intervalSecs = frame.gatewayIntervalSecs.toInt().coerceAtLeast(1)
            )
        }
        _gatewayRoutes.value = gatewayTable.mapValues { it.value.gatewayId }

        if (hearingCount > 1) return
        if (!seenGateway.markIfNew(frame.srcId, frame.seqNum)) {
            pendingGatewayRelays.remove(key)
            return
        }
        if (frame.ttl <= 1u) {
            pendingGatewayRelays.remove(key)
            return
        }

        val relayBase = frame.copy(ttl = (frame.ttl - 1u).toUByte())
        val jitterMs  = incomingLink.ogmInterval.inWholeMilliseconds / (8L + Random.nextLong(0L, 4L))

        scope?.launch {
            delay(jitterMs)
            val finalCount = pendingGatewayRelays.remove(key)?.get() ?: 1
            if (!silent && shouldRelay(finalCount)) {
                linksMap.values.filter { it.id != incomingLink.id }.forEach { outLink ->
                    val intervalMs = outLink.ogmInterval.inWholeMilliseconds
                    val allowed = if (intervalMs < 1000L) {
                        true
                    } else {
                        val rateKey = frame.srcId to outLink.id
                        val lastMs  = lastGatewayRelayTime[rateKey]?.toEpochMilli() ?: 0L
                        (now.toEpochMilli() - lastMs >= intervalMs).also { pass ->
                            if (pass) lastGatewayRelayTime[rateKey] = now
                        }
                    }
                    if (allowed) {
                        val outIntervalSecs = outLink.ogmInterval.inWholeSeconds.coerceIn(0L, 255L).toUByte()
                        txQueue.enqueue(TxEntry(
                            frame         = encode(relayBase.copy(
                                gatewayIntervalSecs = maxOf(frame.gatewayIntervalSecs, outIntervalSecs)
                            )),
                            eligibleLinks = setOf(outLink),
                            flavor        = PacketFlavor.GATEWAY
                        ))
                    }
                }
            }
        }
    }
}
