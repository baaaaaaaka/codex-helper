package engine

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Meta keys owned by the engine.
const (
	metaMarkerSelfTest = "engine_marker_selftest" // "preserved" once our marker came back
	metaGroupPrefix    = "engine_group:"          // + conv id: "1" for a chat with other people
	metaNextLabel      = "engine_next_label"      // next sNNN number
	metaMirrorInit     = "engine_mirror_initialized"
	metaRealignPrefix  = "engine_realign:" // + source id: legacy realignment boundary or timestamp
	metaRehashed       = "engine_legacy_rehashed"
	metaInbox          = "engine_inbox_conv" // conversation id of the delegation inbox
	// metaDiscoveredPrefix + conversation id: a work conversation the
	// mirror created for a local session discovered on disk, until its
	// chat is created (no `new` notices, no control-chat notice):
	// discoveredPending while the session has nothing to mirror (no chat
	// yet, as v0.1.20 skipped empty sessions), discoveredReady once its
	// notice and first records are queued.
	metaDiscoveredPrefix = "engine_discovered:"
	discoveredPending    = "pending"
	discoveredReady      = "ready"
)

// Visible labels, as v0.1.20 posted them (fidelity run): helper notices,
// local prompts, Codex answers, and Codex status (progress, commentary,
// compaction, and turn outcomes other than a cancel).
const (
	labelHelper = "🔧 Helper"
	labelUser   = "🧑‍💻 User"
	labelAnswer = "🤖 ✅ Codex answer"
	labelStatus = "🤖 ⏳ Codex status"
)

// convState is the in-memory state of one conversation. It is guarded by
// Engine.mu and is a cache of the store plus scheduling data that is never
// persisted.
type convState struct {
	steerCheck chan struct{} // wakes reconciliation of a submitted additional input
	// Serializes only native goal mutations, never slow model/fork commands.
	goalMu                               sync.Mutex
	id                                   int64
	label, kind, state, chat, url, title string
	paused, group                        bool
	autoParkOff                          bool
	membersChecked                       time.Time
	membersKnown                         bool
	membersOther                         bool
	cwd, threadID                        string
	forkParent                           int64
	created                              time.Time

	// receive
	cursor       string
	seeded       bool
	lastActivity time.Time // any activity (parking)
	lastUser     time.Time // owner activity: prompt, command, turn end, wake (scan mode hot tier)
	scanLast     string    // newest message id the activity scan reported
	// scanDue: the activity scan showed a change not read yet; such a
	// read goes before the timed polls. scanGen counts the scan's marks,
	// so a read that was already running when the scan marked the chat
	// does not clear it.
	scanDue bool
	scanGen uint64
	// scanSince is when the scan first marked the change not read yet:
	// flagged chats are read oldest flag first (S7b), so one whose read
	// drew a throttle is not overtaken by newer flags.
	scanSince time.Time
	// scanLive is the scan mark (scanGen) of the newest change whose
	// newest message is not one this helper sent (0: none unread): a
	// message of the owner or someone else, read at live priority. A
	// change that shows only the helper's own post is read back in the
	// background.
	scanLive uint64
	// ownPosts are the ids of the messages this helper sent last (S7): a
	// scan whose newest message is one of them shows no new message.
	ownPosts []string
	nextRead time.Time
	// safeAt is the safety read nextReadLocked scheduled (scan mode, idle
	// chat): a read that starts with nextRead still at it, and no scan
	// mark, is that safety read.
	safeAt   time.Time
	reading  bool
	failures int
	// firstRead is closed by this process's first successful read of the
	// chat (read): the reconcile of a turn the previous process left open
	// waits for it, so the prompts sent while the helper was down are
	// admitted (and acknowledged) before that turn's notice.
	firstRead chan struct{}
	readOnce  bool
	seen      map[string]time.Time // ext ids admitted or classified recently

	// runner
	running     *runState
	steering    bool
	nativeQuiet nativeQuietState
	// lastTurnEnd is when a started turn of this conversation last ended:
	// a queued turn admitted before it waited behind it (R-35).
	lastTurnEnd time.Time
	// batchThrough is the last turn named by the latest queue-start notice;
	// those turns need no separate notice as they start.
	batchThrough int64
	recent       map[string]recentPrompt // normalized prompt -> last prompt
	lastDup      int64                   // inbound id of the last duplicate-ignored prompt
	breaker      []time.Time             // message times of recent breaker hits (receive.go)
	// live: a read of this conversation was admitted by this process, so
	// later reads carry live messages. The first read carries what arrived
	// while no helper read the chat (backlog): it never counts toward the
	// breaker (receive.go, finding 8 of the cluster drills).
	live    bool
	capWake time.Time

	// sender
	sending        bool
	lastSend       time.Time
	transcriptOpen bool // finish an accepted native execution even if its chat closes
}

type recentPrompt struct {
	at      time.Time
	inbound int64
}

// runState is a turn being executed.
type runState struct {
	// Serializes wait transitions with silence-notice commits for this turn.
	silenceMu    sync.Mutex
	codexTurnID  string
	steerExpired bool
	turnID       int64
	clientKey    string
	cancelled    bool
	switching    bool
	// lastEvent is the unix ms of the last Codex event (silence tracking).
	lastEvent atomic.Int64
	// Native wait evidence, guarded by Engine.mu; zero for ordinary turns.
	waitID         string
	waitUntil      time.Time
	waitAnnounced  bool
	quietWaitIDs   map[string]struct{}
	quietWaitOrder []string
	quietWaitNext  int
	done           chan struct{}
	// request is the delegation request text of a delegated turn ("" for
	// an ordinary turn).
	request string
}

func randHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

func ms(t time.Time) int64 { return t.UnixMilli() }

func fromMS(v int64) time.Time {
	if v == 0 {
		return time.Time{}
	}
	return time.UnixMilli(v)
}

func plural(n int, one, many string) string {
	if n == 1 {
		return fmt.Sprintf("%d %s", n, one)
	}
	return fmt.Sprintf("%d %s", n, many)
}
