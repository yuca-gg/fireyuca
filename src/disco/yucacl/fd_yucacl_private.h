#ifndef HEADER_fd_src_disco_yucacl_fd_yucacl_private_h
#define HEADER_fd_src_disco_yucacl_fd_yucacl_private_h

/* The yucacl tile keeps the leader's sessions with its Yuca block
   builders: YucaApi v1 (proto/yuca_api.proto) over plaintext
   gRPC, one connection and one session per builder, the primary and
   the secondary ([tiles.yucacl] builders).  fd_yucacl_client.c drives
   each one independently:

   - connect: TCP to the builder, then the HTTP/2 handshake.
   - GetAuthChallenge: a 46 byte challenge.  The sign tile signs the
     label FD_KEYGUARD_YUCA_AUTH_LABEL, with its NUL, followed by
     the challenge (FD_KEYGUARD_PAYLOAD_YUCA_AUTH, role yucacl).
   - InitSchedulerStream: its first message is the AuthProof (the
     challenge, the base58 identity, the base58 signature, and
     holds_later_slot_batches: pack keeps a batch for a later slot, up
     to FD_YUCACL_HOLD_SLOTS_AHEAD ahead, until that slot, so the
     builder may send it before that slot's LeaderState, and
     capabilities, the FD_YUCACL_CAP_* messages this client can send).
     The builder
     answers an accepted proof with a BuilderHeartBeat at once: that
     first message makes the session live.  The stream ending
     before it is a refused proof.
   - live: a ValidatorHeartBeat at once and every 5 s, a Pong for each
     Ping, GetBuilderConfig at once and every 5 s (the active session's
     config drives the TPU advert and the shred receivers, below).
   - The connection is closed, and opened again after a randomized
     exponential backoff, when it breaks, a unary call gets no answer
     in 5 s, the scheduler stream ends, or no BuilderHeartBeat came for
     6 s since the connect or the last one (the builder sends one every
     2 s).
   - the leader state: pack publishes its leader slot's state on
     pack_yucacl (fd_yucacl.h); the latest is kept and sent, as a
     LeaderState on the scheduler stream, to the session the slot
     belongs to: at once on a new slot, otherwise from that session's
     step.  A slot belongs to the session active as its first state
     comes, if pack opened it with the block the builder's in the
     current ownership generation; to none otherwise, nor after any
     change of the active session: a builder that becomes active, or
     takes over from the other, mid-slot builds from the next leader
     slot, which pack opens in client mode.  slot_remaining_ns is
     measured as it is sent, at most 2 s.  A state whose slot ended over
     FD_YUCACL_LEADER_STATE_GRACE_NS ago is dropped, not sent.
   - set-identity: the admin tile halts this tile with the other
     signers, before the sign tile takes the new key, and unhalts it
     after (fd_admin_tile.c).  The halt closes both sessions made under
     the old identity and takes the new one; the unhalt connects both
     at once and proves the new identity.
   - set-yucacl (fd_yucacl_ctl.h): --disable closes both sessions and
     connects none until --enable, which connects both at once; with
     no session active the block goes back to pack and gossip
     advertises this validator's own TPU at once, without the grace.
     A builder's new address closes its session and connects to the
     new one at once.

   The leader builds with one session at a time, the active one
   (fd_yucacl_refresh_active): the first healthy session, live with its
   config, whose last BuilderHeartBeat does not say standby.  With the
   bundle tile, none until the block engine reported a block builder
   (the bundle tile's report, which pack's tip crank names: without it
   the crank cannot run), and from then on whether the block engine
   stays or goes, as the report stays in use.  Without the bundle tile
   pack has no crank, and a session is active at once.  The
   builder sets standby in every heartbeat (and sends a heartbeat on
   every session when its role changes), so a switch, mid-slot
   included, follows the heartbeat at once.

   What the active session's config drives (fd_yucacl_fanout.c, see
   fd_yucacl.h): gossip advertises the active builder's TPU as this
   validator's, kept through FD_YUCACL_TPU_GRACE_NS with no active
   session, and the shred tiles also send this validator's shreds to
   the active builder's shred receivers.

   The Jito bundles the bundle tile tees (fd_yucacl_bundle.c) go to the
   active builder on ForwardBundles streams, apart from the scheduler
   stream: [tiles.yucacl] bundle_streams of them on
   each live session, each opened with that session's AuthProof as its
   first message, the bundles round robin over the active session's.
   The gRPC client has one transmit op for all its streams, so a bundle
   is written only when its stream and the connection take all of it at
   once (fd_grpc_client_stream_send_fits), leaving
   FD_YUCACL_BUNDLE_CONN_RESERVE bytes of the connection's window to the
   other streams: a bundle stream the builder holds never holds back
   the session's own messages.  A bundle stream that ends opens again
   FD_YUCACL_BUNDLE_REOPEN_NS later.

   Capabilities.  A message an older builder does not know ends its
   stream, so the two below go only to a session whose last
   BuilderHeartBeat announced it takes them (capabilities, the
   FD_YUCACL_CAP_* bits; none on a new connection until its first
   heartbeat).

   The leader's own transactions (fd_yucacl_txn.c).  While the builder
   builds the block pack keeps every transaction that is neither a
   bundle member nor the builder's out of it.  Through the leader
   window of a builder, the tile reads dedup's output
   (dedup_resolv, unreliable: dedup never waits for it, and what the
   tile misses is counted as the link's overrun) and forwards a copy of
   each one, simple votes aside, to the active builder as
   ForwardedTransactions on its ForwardBundles streams, up to
   FD_YUCACL_TXN_PER_MSG and FD_YUCACL_TXN_MSG_MAX bytes a message,
   after the bundles.  The window opens FD_YUCACL_FWD_LEAD_SLOTS before
   the leader window's first slot, as replay's next leader message says
   it is at most that many slots ahead, while the active builder holds
   the block (fd_yucacl_txn_next_leader), or else with the first leader
   state of a slot the active builder owns, and ends with the last one's slot
   (fd_yucacl_txn_window); what still waits then is dropped, counted:
   the builder can no longer put it in a block of this leader.  Outside
   it nothing is read.  Needs FD_YUCACL_CAP_FORWARD_TXNS; without it
   nothing is read past the frag's descriptor and pack's drop is all
   that happens.  They wait in a queue of FD_YUCACL_TXN_QUEUE_DEPTH, and
   FD_YUCACL_TXN_QUEUE_BYTES of payload, while no stream takes a
   message; a full queue drops its oldest.

   The slot report (fd_yucacl_report.c).  As a leader slot ends pack
   publishes what it counted in it (yucacl_slot, fd_yucacl_slot_t).
   For a slot a builder owned to its end the tile adds its own counts
   and sends them as a ClientSlotReport on the scheduler stream of that
   builder's session, FD_YUCACL_REPORT_DELAY_NS later (the batches that
   came after the slot's end are in by then).  Needs
   FD_YUCACL_CAP_SLOT_REPORT.

   The block (fd_yucacl_batch.c).  While a session is active, its
   builder builds the block: the tile sets OVERRIDE_ACTIVE in the status
   word (fd_yucacl.h) and pack runs in client mode (fd_pack_tile_yucacl.c)
   from the next leader slot it opens.
   The active builder's MultipleAtomicTxnBatch are decoded, each
   AtomicTxnBatch checked and its transactions queued, then handed to
   verify (yucacl_verify) as credits allow, stamped with the ownership
   generation, while the tile owns the block.  A batch of a session that
   is not the active one is refused (OUTSIDE_LEADER_SLOT).  When the
   active session goes away or turns standby, the tile asks pack to
   retire the builder's pending batches (a new ownership generation),
   drops what it still queues, and once pack acknowledged gives the
   block back (or keeps it, for the next active session).  A new active
   session takes the block once gossip took its TPU (fd_yucacl_tpu_advert).

   The results (fd_yucacl_results.c).  Every batch gets one, from the
   tile, pack (pack_yucacl), execle (execle_yucacl) or motor (poh_yucacl),
   queued on the session it came from (by scheduler_gen) and sent on
   its scheduler stream, up to FD_YUCACL_RESULTS_PER_MSG per
   MultipleAtomicTxnBatchResult, when the stream takes the message whole
   (fd_grpc_client_stream_send_fits).  Those queued when the connection
   closes, for any reason, go with it (a result only answers batches
   of its own connection), and the session takes a new scheduler_gen,
   so those of its batches that come later are dropped too; set-identity
   drops them as well.  While a
   session's queue is full and its stream open, a result for it stays in its link (fd_yucacl_result_hold, at most
   FD_YUCACL_RESULT_HOLD_NS); one dropped (the queue full) while the
   stream is open closes the session.
   leader_residence_us is the time from the batch's message arriving to
   its result being encoded, leader_queue_us from that arrival to pack's
   first decision on the batch (queue_us, fd_yucacl.h), and
   leader_not_ready_us and leader_head_us the two parts of it the batch
   spent at the head of pack's queue (not_ready_us and head_us).

   Observability.  Each connection, once its HTTP/2 handshake is done,
   sends an HTTP/2 PING every [2.5,5) s, one in flight at a time, for
   the round trip only (RttSampleNanos ...): a PING the builder never
   acknowledges stops the measure, not the session, whose liveness is
   the BuilderHeartBeat silence.  The batches queued for verify are
   tracked by the slot they are for (fd_yucacl_ingress.c): when the
   first came against the slot end, and whether one came by the end of a
   leader slot a builder owned to its end.  Housekeeping warns
   every 30 s while no session is healthy. */

#include "fd_yucacl.h"
#include "fd_yucacl_result.h"
#include "fd_yucacl_ctl.h"
#include "proto/yuca_api.pb.h"
#include "../fd_clock_tile.h"
#include "../fd_txn_m.h"
#include "../keyguard/fd_keyguard_client.h"
#include "../keyguard/fd_keyswitch.h"
#include "../bundle/fd_keepalive.h"
#include "../../waltz/fd_rtt_est.h"
#include "../../util/hist/fd_histf.h"
#include "../metrics/generated/fd_metrics_yucacl.h"
#include "../../ballet/base58/fd_base58.h"
#include "../../waltz/grpc/fd_grpc_client.h"
#include "../../util/net/fd_net_headers.h"
#include "../stem/fd_stem.h"

#define FD_YUCACL_HEARTBEAT_NS (5000000000L) /* ValidatorHeartBeat period */
#define FD_YUCACL_CONFIG_NS    (5000000000L) /* GetBuilderConfig period */
#define FD_YUCACL_REQUEST_NS   (5000000000L) /* a unary call's answer, at most */
#define FD_YUCACL_SILENCE_NS   (6000000000L) /* no BuilderHeartBeat for this long: reconnect */
#define FD_YUCACL_BACKOFF_NS   ( 250000000L) /* the first reconnect waits [1/2,1) of this ... */
#define FD_YUCACL_BACKOFF_LG_MAX (2)         /* ... doubled per failure, at most 2^2 times (1 s) */
#define FD_YUCACL_LEADER_STATE_GRACE_NS (10000000L) /* a leader state is sent up to this long after its slot ended */
#define FD_YUCACL_SLOT_REMAINING_MAX_NS (2000000000L) /* slot_remaining_ns at most: the builder refuses more (NoTiming) */
#define FD_YUCACL_TPU_GRACE_NS (5000000000L) /* no active session: gossip keeps the builder's TPU this long */
#define FD_YUCACL_PING_NS      (5000000000L) /* an HTTP/2 PING every [1/2,1) of this, for the RTT */
#define FD_YUCACL_NO_SESSION_LOG_NS (30000000000L) /* no healthy session: warn this often */

#define FD_YUCACL_BUNDLE_STREAM_MAX   (4UL)
#define FD_YUCACL_BUNDLE_CONN_RESERVE (32768UL)
#define FD_YUCACL_BUNDLE_REOPEN_NS    (1000000000L)
#define FD_YUCACL_BUNDLE_QUEUE_DEPTH  (256UL)       /* bundles waiting for a stream with room: a Block Engine burst at the leader's slots */

/* The messages a builder takes only if it says so (AuthProof and
   BuilderHeartBeat capabilities) */

#define FD_YUCACL_CAP_FORWARD_TXNS (1UL) /* ForwardedTransactions */
#define FD_YUCACL_CAP_SLOT_REPORT  (2UL) /* ClientSlotReport */

#define FD_YUCACL_TXN_SZ_MAX      FD_TPU_MTU /* ForwardedTransaction data, at most: a v1 transaction's 4096 bytes */
#define FD_YUCACL_TXN_PER_MSG     (32UL)    /* ForwardedTransaction in a message, at most */
#define FD_YUCACL_TXN_MSG_MAX     (16384UL) /* an encoded ForwardedTransactions message, at most: it leaves a stream's window room for bundles */
#define FD_YUCACL_TXN_QUEUE_DEPTH (16384UL) /* transactions waiting for a stream with room */
#define FD_YUCACL_TXN_QUEUE_BYTES (FD_YUCACL_TXN_QUEUE_DEPTH*FD_TXN_MTU_V0+FD_YUCACL_TXN_SZ_MAX) /* their payloads: a full queue of up to 1232 bytes each, and the bytes a wrap skips; at least 4928 of 4096 bytes */
#define FD_YUCACL_TXN_ENC_MAX     (FD_YUCACL_TXN_SZ_MAX+14UL) /* an encoded element: the element and data 3 each of framing, source 2, age_us 6 */
#define FD_YUCACL_TXN_WINDOW_GAP_NS (400000000L) /* a leader slot not the last of its window keeps the window open this long past its end, for the next one's first leader state */
#define FD_YUCACL_TXN_EARLY_SLOT_NS (400000000L) /* the window opened ahead of the leader window's first slot stays open, for that slot's first leader state, this long (the longest slot) per slot to it and one more */
FD_STATIC_ASSERT( FD_YUCACL_TXN_SZ_MAX ==sizeof(((yuca_types_ForwardedTransaction  *)0)->data.bytes),                                 yucacl_txn_sz  );
FD_STATIC_ASSERT( FD_YUCACL_TXN_PER_MSG==sizeof(((yuca_types_ForwardedTransactions *)0)->txns)/sizeof(yuca_types_ForwardedTransaction), yucacl_txn_cnt );
FD_STATIC_ASSERT( FD_YUCACL_TXN_ENC_MAX+4UL<=FD_YUCACL_TXN_MSG_MAX,                                                                   yucacl_txn_msg ); /* the largest always goes, alone */
FD_STATIC_ASSERT( !(FD_YUCACL_TXN_QUEUE_DEPTH & (FD_YUCACL_TXN_QUEUE_DEPTH-1UL)),                                                     yucacl_txn_depth );
FD_STATIC_ASSERT( FD_YUCACL_TXN_SZ_MAX<=FD_YUCACL_TXN_QUEUE_BYTES,                                                                     yucacl_txn_bytes );

#define FD_YUCACL_REPORT_MAX      (8UL)         /* slot reports waiting for their time: two leader windows */
#define FD_YUCACL_REPORT_DELAY_NS (1000000000L) /* a slot's report goes this long after pack closed it */
#define FD_YUCACL_REPORT_RETRY_NS (1000000L)    /* and is tried again this long after its stream did not take it */

#define FD_YUCACL_BATCH_MSG_MAX   (8UL)    /* AtomicTxnBatch in a MultipleAtomicTxnBatch, more refuses the message */
#define FD_YUCACL_PENDING_MAX     FD_YUCACL_VERIFY_DEPTH /* transactions waiting for yucacl_verify */
#define FD_YUCACL_DRAIN_MAX       FD_YUCACL_VERIFY_BURST /* handed to verify per credit */
FD_STATIC_ASSERT( FD_YUCACL_DRAIN_MAX==FD_YUCACL_BATCH_MSG_MAX*FD_YUCACL_TXN_MAX, yucacl_drain );
#define FD_YUCACL_RESULT_MAX      (2048UL) /* results waiting, per session */
#define FD_YUCACL_RESULT_HOLD_NS  (100000000L) /* a result frag waits this long, at most, in its link for room in its session's queue */
#define FD_YUCACL_ORDER_HOLD_NS   (1000000L)   /* a COMMITTED waits this long, at most, for the earlier answers (fd_yucacl_order.c) */
#define FD_YUCACL_ORD_WINDOW      (65536UL)    /* answer numbers tracked past the first not read */
FD_STATIC_ASSERT( !(FD_YUCACL_ORD_WINDOW & (FD_YUCACL_ORD_WINDOW-1UL)) && FD_YUCACL_ORD_WINDOW%64UL==0UL, yucacl_ord_window );

/* The producers of the results (result_in_src) */

#define FD_YUCACL_SRC_PACK   (0)
#define FD_YUCACL_SRC_EXECLE (1)
#define FD_YUCACL_SRC_MOTOR  (2)
#define FD_YUCACL_SRC_CNT    (3)
#define FD_YUCACL_RESULTS_PER_MSG (64UL)
#define FD_YUCACL_RESIDENCE_CNT   (4096UL) /* batch arrival stamps, per session, by seq_id */
#define FD_YUCACL_IN_MAX          (72UL)   /* polled ins: pack, bundle, motor and the execle tiles */
#define FD_YUCACL_INGRESS_CNT     (8UL)    /* slots the batches are tracked for, direct mapped */
#define FD_YUCACL_INGRESS_RETAIN_NS (1000000000L) /* a slot's ingress is counted this long after its end */
FD_STATIC_ASSERT( !(FD_YUCACL_INGRESS_CNT & (FD_YUCACL_INGRESS_CNT-1UL)), yucacl_ingress_pow2 );

/* FD_YUCACL_RESULT_MSG_MAX bounds an encoded result message: a result
   is at most 30+NotCommitted bytes (seq_id and leader_residence_us 6
   each, leader_queue_us, leader_not_ready_us and leader_head_us 4 each,
   the element and the oneof 3 each of framing), Committed being
   smaller; the SchedulerMessage and SchedulerMessageV0 envelopes 4
   each and the gRPC header 5. */

#define FD_YUCACL_RESULT_MSG_MAX (13UL+FD_YUCACL_RESULTS_PER_MSG*(30UL+yuca_types_NotCommitted_size))
FD_STATIC_ASSERT( FD_YUCACL_TXN_MAX*(2UL+yuca_types_TransactionCommittedResult_size)<=yuca_types_NotCommitted_size, yucacl_not_committed_larger );
FD_STATIC_ASSERT( !(FD_YUCACL_RESIDENCE_CNT & (FD_YUCACL_RESIDENCE_CNT-1UL)), yucacl_residence_pow2 );
FD_STATIC_ASSERT( sizeof(((yuca_types_Packet *)0)->data.bytes)==FD_TPU_MTU, yucacl_packet_mtu );

FD_STATIC_ASSERT( FD_YUCACL_BUNDLE_STREAM_MAX==FD_METRICS_ENUM_YUCACL_BUNDLE_STREAM_CNT, yucacl_bundle_streams );
FD_STATIC_ASSERT( FD_YUCACL_BUNDLE_TXN_MAX==sizeof(((yuca_types_ForwardedBundle *)0)->packets)/sizeof(yuca_types_Packet), yucacl_bundle_txns );
FD_STATIC_ASSERT( FD_YUCACL_SHRED_SOCK_MAX==sizeof(((yuca_types_YucaConfig *)0)->shred_socks)/sizeof(yuca_types_Socket), yucacl_shred_socks );

/* FD_YUCACL_BUF_MAX bounds a gRPC message either way, and sizes the
   HTTP/2 buffers: 64 KiB holds the session's messages, a builder's
   MultipleAtomicTxnBatch (up to 60 KiB of body, 61440 bytes) and a
   results message (FD_YUCACL_RESULT_MSG_MAX). */

#define FD_YUCACL_BUF_MAX (65536UL)
FD_STATIC_ASSERT( FD_YUCACL_RESULT_MSG_MAX<=FD_YUCACL_BUF_MAX, yucacl_result_msg_fits_buf );

/* A ForwardBundlesMessage: a ForwardedBundle whole, ForwardedTransactions
   up to FD_YUCACL_TXN_MSG_MAX as fd_yucacl_txn_step encodes them (the
   nanopb bound of 32 of the largest is not what goes) */
FD_STATIC_ASSERT( 6UL+yuca_types_ForwardedBundle_size<=FD_YUCACL_BUF_MAX, yucacl_bundle_fits );
FD_STATIC_ASSERT( FD_YUCACL_TXN_MSG_MAX+5UL<=FD_YUCACL_BUF_MAX,           yucacl_txns_fit   );

/* FD_YUCACL_SESSION_MAX: the primary and the secondary builder */

#define FD_YUCACL_SESSION_MAX (2UL)
FD_STATIC_ASSERT( FD_YUCACL_SESSION_MAX==FD_METRICS_ENUM_YUCACL_SESSION_CNT, yucacl_session_metrics );
FD_STATIC_ASSERT( FD_YUCACL_SESSION_MAX==FD_YUCACL_CTL_BUILDER_MAX,         yucacl_ctl_builders    );

/* request_ctx of the gRPC calls */

#define FD_YUCACL_REQ_CHALLENGE (0UL)
#define FD_YUCACL_REQ_CONFIG    (1UL)
#define FD_YUCACL_REQ_STREAM    (2UL)
#define FD_YUCACL_REQ_BUNDLE    (3UL) /* +i: ForwardBundles stream i */

/* The session states (FD_YUCACL_STATE_*) and the TPU advert states
   (FD_YUCACL_ADVERT_*) are in fd_yucacl_ctl.h */

struct fd_yucacl_metrics {
  ulong connect          [ FD_YUCACL_SESSION_MAX                 ];
  ulong disconnect       [ FD_YUCACL_SESSION_MAX                 ];
  ulong disconnect_reason[ FD_METRICS_ENUM_YUCACL_DISCONNECT_CNT ];
  ulong auth             [ FD_METRICS_ENUM_YUCACL_OUTCOME_CNT    ];
  ulong heartbeat_tx      [ FD_METRICS_ENUM_YUCACL_OUTCOME_CNT    ];
  ulong heartbeat_rx;
  fd_histf_t heartbeat_delta[ FD_YUCACL_SESSION_MAX ][1]; /* BuilderHeartBeat time_sent to its arrival, by session */
  ulong pong_tx           [ FD_METRICS_ENUM_YUCACL_OUTCOME_CNT    ];
  fd_histf_t pong_delay[1];      /* a Ping's arrival to its Pong written */
  ulong ping_acked        [ FD_YUCACL_SESSION_MAX                 ];
  ulong healthy_transition[ FD_METRICS_ENUM_YUCACL_TRANSITION_CNT ];
  ulong stream_transition [ FD_METRICS_ENUM_YUCACL_TRANSITION_CNT ];
  ulong config           [ FD_METRICS_ENUM_YUCACL_OUTCOME_CNT    ];
  ulong malformed;
  ulong active_switch;   /* the active session became the other one */
  ulong both_active;     /* both builders started saying they build at once */
  ulong leader_state[ FD_METRICS_ENUM_YUCACL_LEADER_STATE_CNT ];
  fd_histf_t leader_state_delay[1]; /* pack publishing a slot's first leader state to it written, in ticks */
  ulong tpu_grace_expired;
  ulong bundle_stream_opened[ FD_METRICS_ENUM_YUCACL_BUNDLE_STREAM_CNT ];
  ulong bundle_stream_ended [ FD_METRICS_ENUM_YUCACL_BUNDLE_STREAM_CNT ];
  ulong bundle_sent         [ FD_METRICS_ENUM_YUCACL_BUNDLE_STREAM_CNT ];
  ulong bundle_stream_full  [ FD_METRICS_ENUM_YUCACL_BUNDLE_STREAM_CNT ];
  ulong bundle_dropped      [ FD_METRICS_ENUM_YUCACL_BUNDLE_DROP_CNT   ];
  ulong local_txn           [ FD_METRICS_ENUM_YUCACL_LOCAL_TXN_CNT     ];
  ulong txn_send_blocked    [ FD_METRICS_ENUM_YUCACL_TXN_SEND_BLOCKED_CNT ];
  ulong slot_report         [ FD_METRICS_ENUM_YUCACL_SLOT_REPORT_CNT   ];
  ulong batch_msg_rx;
  ulong batch_rx            [ FD_METRICS_ENUM_YUCACL_BATCH_RX_CNT      ];
  ulong txn_published;
  ulong atomic_batch_published;
  ulong slot_ingress        [ FD_METRICS_ENUM_YUCACL_SLOT_INGRESS_CNT  ];
  ulong slot_ingress_txn    [ FD_METRICS_ENUM_YUCACL_SLOT_END_CNT      ];
  ulong healthy_slot        [ FD_METRICS_ENUM_YUCACL_HEALTHY_SLOT_CNT  ];
  fd_histf_t ingress_lead[1];   /* an owned slot's last batch by its end to its end */
  ulong result_sent         [ FD_METRICS_ENUM_YUCACL_RESULT_CNT        ];
  ulong result_dropped      [ FD_METRICS_ENUM_YUCACL_RESULT_DROP_CNT   ];
  ulong result_backpressured;
  fd_histf_t result_queue_peak[1]; /* per leader slot */
  ulong result_reordered;
  ulong result_skipped;
  ulong result_gap[ FD_METRICS_ENUM_YUCACL_RESULT_GAP_CNT ];
  fd_histf_t result_lag[ FD_YUCACL_SRC_CNT ][1]; /* by producer */
  fd_histf_t result_queue_delay[1]; /* a result read to its message written */
  ulong result_msg          [ FD_METRICS_ENUM_YUCACL_OUTCOME_CNT       ];
  ulong step                [ FD_METRICS_ENUM_YUCACL_STEP_TRIGGER_CNT  ];
  ulong takeover;
  ulong release;
  fd_histf_t rx_wake[1];         /* the kernel timestamp of a read to the start of its step */
  fd_histf_t batch_rx_kernel[1]; /* the kernel timestamp of a batch's read to the batch handled */
};

typedef struct fd_yucacl_metrics fd_yucacl_metrics_t;

struct fd_yucacl_out {
  ulong       idx;    /* ULONG_MAX without the link */
  fd_wksp_t * mem;
  ulong       chunk0;
  ulong       wmark;
  ulong       chunk;
};

typedef struct fd_yucacl_out fd_yucacl_out_t;

/* fd_yucacl_pending_t is a transaction of a batch queued for verify */

struct fd_yucacl_pending {
  long   rx_ns;             /* when its message arrived */
  ulong  max_schedule_slot;
  uint   seq_id;
  ushort scheduler_gen;
  ushort payload_sz;
  ushort txn_t_sz;          /* 0 if it does not parse */
  uchar  batch_idx;
  uchar  batch_cnt;
  uchar  revert_on_error;
  uchar  payload[ FD_TPU_MTU ];
  uchar  txn_t[ FD_TXN_MAX_SZ ] __attribute__((aligned(alignof(fd_txn_t))));
};

typedef struct fd_yucacl_pending fd_yucacl_pending_t;

/* fd_yucacl_residence_t: when the message of batch seq_id arrived.  A
   stamp a later seq_id overwrote, or none, makes leader_residence_us 0
   (unknown). */

struct fd_yucacl_residence {
  long   rx_ns;   /* 0 if never stamped */
  uint   seq_id;
  ushort scheduler_gen;
};

typedef struct fd_yucacl_residence fd_yucacl_residence_t;

/* What the tile counts into a slot report, cumulative: its own metrics
   and those it reads from the bundle and execle tiles */

#define FD_YUCACL_REPORT_BUNDLES_FORWARDED (0)
#define FD_YUCACL_REPORT_BUNDLES_DROPPED   (1) /* and 2, 3: by YucaclBundleDrop */
#define FD_YUCACL_REPORT_TXNS_FORWARDED    (4)
#define FD_YUCACL_REPORT_TXNS_FWD_DROPPED  (5)
#define FD_YUCACL_REPORT_BE_BUNDLES_RX     (6)
#define FD_YUCACL_REPORT_BE_PACKETS_RX     (7)
#define FD_YUCACL_REPORT_EXECLE_BUSY_TICKS (8)
#define FD_YUCACL_REPORT_CUM_CNT           (9)

/* fd_yucacl_ingress_t: the batches queued for verify for one slot
   (fd_yucacl_ingress.c) */

struct fd_yucacl_ingress {
  ulong slot;        /* ULONG_MAX if unused */
  long  slot_end_ns; /* 0 while no leader state named the slot */
  long  first_rx_ns; /* the first batch's message arrival, 0 if none yet */
  long  last_rx_ns;  /* the last batch's message arrival at or before slot_end_ns, 0 if none */
  long  last_any_rx_ns; /* the last batch's message arrival, 0 if none */
  ulong txn_cnt;
  uchar owned;       /* a builder owns the slot: from its first leader state, until a change of the active session or pack takes it back */
  uchar reclaimed;   /* pack took it back while a builder owned it */
  uchar ended;       /* past its end, HealthyLeaderSlot counted if a builder owned it to there */
  uchar done;        /* SlotIngress counted: later batches only count their transactions */
  ushort owner_gen;  /* the scheduler_gen of the session that owned the slot at its last leader state, if owned */
  ulong report_base[ FD_YUCACL_REPORT_CUM_CNT ]; /* the counts a slot report takes its own from, as the slot's first leader state came */
};

typedef struct fd_yucacl_ingress fd_yucacl_ingress_t;

#define FD_YUCACL_IN_KIND_PACK   (0)
#define FD_YUCACL_IN_KIND_BUNDLE (1)
#define FD_YUCACL_IN_KIND_RESULT (2) /* execle_yucacl, poh_yucacl */
#define FD_YUCACL_IN_KIND_TXN    (3) /* dedup_resolv */
#define FD_YUCACL_IN_KIND_SLOT   (4) /* yucacl_slot */
#define FD_YUCACL_IN_KIND_REPLAY (5) /* replay_slot: its next leader messages */

/* fd_yucacl_txn_t is a transaction of the leader's own queued for the
   active builder (fd_yucacl_txn.c), its payload at off (free running)
   in the tile's txn_data */

struct fd_yucacl_txn {
  ulong  off;
  long   rx_ns;   /* when the validator received it, 0 if unknown */
  ushort sz;
  uchar  source;  /* a yuca_types_TxnSource */
};

typedef struct fd_yucacl_txn fd_yucacl_txn_t;

/* fd_yucacl_report_t is a slot's ClientSlotReport waiting for its time
   (fd_yucacl_report.c) */

struct fd_yucacl_report {
  long                        due_ns;
  ushort                      scheduler_gen; /* of the session that owned the slot */
  yuca_types_ClientSlotReport msg;
};

typedef struct fd_yucacl_report fd_yucacl_report_t;

struct fd_yucacl_tile;

/* fd_yucacl_session_t is the session with one builder.  The gRPC
   callbacks get it as their app_ctx. */

struct fd_yucacl_session {
  struct fd_yucacl_tile * tile;
  ulong                   idx;  /* in [tiles.yucacl] builders: 0 the primary, 1 the secondary */

  /* The builder (network byte order), and its address as configured */
  uint   builder_ip4;
  ushort builder_port;
  char   url[ FD_URL_MAX ];

  /* TCP socket */
  int  tcp_sock;               /* -1 when disconnected */
  uint tcp_sock_connected : 1;
  uint sock_in_epoll      : 1; /* the tile registered tcp_sock with its waker set */
  uint epoll_out_armed    : 1;
  int  reset_reason;           /* FD_METRICS_ENUM_YUCACL_DISCONNECT_V_*_IDX a callback asks for, or -1 */

  /* gRPC client */
  fd_grpc_client_t *       grpc_client;
  fd_grpc_client_metrics_t grpc_metrics[1];

  /* Session (zero on every connection) */
  fd_grpc_h2_stream_t * stream;         /* InitSchedulerStream, or NULL */
  int                   challenge_wait; /* GetAuthChallenge sent, not answered */
  int                   proof_ready;    /* proof signed, the stream not opened yet */
  int                   live;           /* the builder accepted the proof */
  int                   config_wait;    /* GetBuilderConfig sent, not answered */
  int                   config_ok;      /* a config came on this connection */
  int                   standby;        /* the last BuilderHeartBeat said standby: the builder keeps the session but does not build */
  ulong                 caps;           /* the last BuilderHeartBeat's capabilities (FD_YUCACL_CAP_*), 0 before the first */
  int                   pong_pending;
  uint                  pong_id;
  long                  pong_rx_ns;     /* when the Ping pong_id answers came */
  long                  last_rx;        /* the connect, or the last BuilderHeartBeat */
  long                  next_heartbeat;
  long                  next_config;
  yuca_types_AuthProof  proof;
  fd_keepalive_t        keepalive[1];   /* the HTTP/2 PING in flight, if any */
  fd_rtt_estimate_t     rtt[1];         /* the PING round trips of this connection */

  /* ForwardBundles streams (fd_yucacl_bundle.c), of this connection */
  fd_grpc_h2_stream_t * bundle_stream[ FD_YUCACL_BUNDLE_STREAM_MAX ]; /* NULL while closed */
  long                  bundle_reopen[ FD_YUCACL_BUNDLE_STREAM_MAX ]; /* the earliest it opens again */
  ulong                 bundle_next;                                  /* round robin cursor */

  /* The results owed to this builder (fd_yucacl_results.c), on this
     connection: a close drops them.  scheduler_gen names this session's builder among the
     batches and results in flight: a new identity gives it a new one. */
  ushort                scheduler_gen;
  ulong                 result_head;
  ulong                 result_cnt;
  fd_yucacl_result_t    result   [ FD_YUCACL_RESULT_MAX    ];
  long                  result_read_ns[ FD_YUCACL_RESULT_MAX ]; /* when the tile read each, by queue position */
  fd_yucacl_residence_t residence[ FD_YUCACL_RESIDENCE_CNT ];

  /* The last builder config, kept across connections */
  yuca_types_YucaConfig config;
  long                  config_ts;  /* 0 before the first */

  /* Reconnect backoff */
  uint backoff_lg;
  long backoff_until;
};

typedef struct fd_yucacl_session fd_yucacl_session_t;

struct fd_yucacl_tile {
  fd_keyguard_client_t keyguard_client[1];

  uchar identity    [ 32 ];
  char  identity_b58[ FD_BASE58_ENCODED_32_SZ ];

  /* set-identity */
  fd_keyswitch_t * keyswitch;
  int              halted;      /* the identity is switching: no connection, no signature */

  /* set-yucacl, get-yucacl (fd_yucacl_ctl.h) */
  fd_yucacl_ctl_t * ctl;        /* NULL without the control (a test) */
  int               enabled;    /* 0 while set-yucacl holds the client off: no connection */

  fd_yucacl_session_t session[ FD_YUCACL_SESSION_MAX ];
  ulong               session_cnt;     /* builders configured, 1 or 2; set-yucacl may add the secondary */
  ulong               active_idx;      /* the session the leader builds with, ULONG_MAX if none (fd_yucacl_refresh_active) */
  ulong               last_active_idx; /* the session that was active last, ULONG_MAX if none yet */
  int                 both_active;     /* both sessions are healthy and say they build */

  /* The leader state from pack (pack_yucacl), for the session its slot belongs to */
  fd_wksp_t *              pack_in_mem;
  ulong                    pack_in_chunk0;
  ulong                    pack_in_wmark;
  fd_yucacl_leader_state_t leader_state_rx; /* during_frag's copy */
  fd_yucacl_leader_state_t leader_state;    /* the latest, slot ULONG_MAX if none */
  int                      leader_owned;    /* leader_state's slot belongs to the active session */
  int                      leader_pending;  /* leader_state owed to the active session */
  long                     leader_pub_ticks; /* when pack published the first state of leader_state's slot, 0 if unknown */
  int                      leader_unsent;    /* that slot's first state was not written yet (LeaderStateDelayNanos) */
  ulong                    reclaim_until;    /* the last slot of the leader window pack took back, 0 if none: batches up to it are answered OUTSIDE_LEADER_SLOT */

  /* The block engine's builder report (fd_yucacl.h), NULL without the bundle tile: then no wait for it */
  fd_yucacl_fee_t const *  fee;
  int                      block_builder;        /* the block engine reported a block builder, ever */
  int                      block_builder_warned; /* a session could have been active without one */

  /* What the active session's config drives (fd_yucacl_fanout.c) */
  fd_yucacl_out_t gossip_out;      /* yucacl_gossip */
  fd_yucacl_out_t shred_out;       /* yucacl_shred */
  ulong const *   gossip_fseq;     /* gossip's fseq of yucacl_gossip, NULL without */
  int             fanout_due;      /* the step ran: the active session or its config may have changed */
  fd_ip4_port_t   adv_tpu;         /* the builder TPU gossip advertises, 0 for this validator's */
  fd_ip4_port_t   adv_tpu_fwd;
  long            tpu_grace_start; /* a builder's TPU advertised with no active session since, 0 if not */
  ulong           gossip_target;   /* gossip took the builder's TPU once its fseq reaches this */
  yuca_types_YucaConfig const * adv_cfg; /* the session config the last valid TPU came from, NULL if none yet */
  ulong           shred_cnt;       /* the shred receivers published */
  fd_ip4_port_t   shred_sock[ FD_YUCACL_SHRED_SOCK_MAX ];

  /* Jito bundles forwarded to the active builder (fd_yucacl_bundle.c) */
  ulong              bundle_stream_cnt;   /* [tiles.yucacl] bundle_streams */
  ulong              bundle_in_idx;       /* the polled in of bundle_yucacl, ULONG_MAX without */
  fd_wksp_t *        bundle_in_mem;
  ulong              bundle_in_chunk0;
  ulong              bundle_in_wmark;
  fd_yucacl_bundle_t bundle_staged;       /* the frag, copied in during_frag */
  fd_yucacl_bundle_t bundle_queue[ FD_YUCACL_BUNDLE_QUEUE_DEPTH ];
  ulong              bundle_head;
  ulong              bundle_cnt;
  ulong              bundle_pb_sz;        /* the queue head encoded in bundle_pb, 0 if not yet */
  ulong              bundle_full_mask;    /* the streams whose window the queue head counted full */
  uchar              bundle_pb[ yuca_types_ForwardedBundle_size+8UL ]; /* the ForwardBundlesMessage's framing of it is 4 */

  /* The leader's own transactions forwarded to the active builder
     (fd_yucacl_txn.c) */
  fd_frag_meta_t const * txn_in_mcache;   /* dedup_resolv, NULL without (a test) */
  ulong                  txn_in_seq;      /* the next frag of it the tile reads */
  uchar                  txn_rx[ FD_TPU_PARSED_MTU ] __attribute__((aligned(alignof(fd_txn_m_t)))); /* during_frag's copy */
  ulong                  txn_rx_sz;
  int                    txn_step_due;    /* some were queued since the last step: one step once dedup_resolv is drained */
  long                   txn_window_end;  /* the leader window's end, 0 outside one: nothing is read */
  fd_wksp_t *            replay_in_mem;   /* replay_slot, NULL without (a test) */
  ulong                  replay_in_chunk0;
  ulong                  replay_in_wmark;
  ulong                  next_leader_reset_slot; /* during_frag's copy of replay's next leader message: its slot, */
  ulong                  next_leader_slot;       /* and its next leader slot */
  ulong                  txn_head;
  ulong                  txn_cnt;
  ulong                  txn_wpos;        /* where the next payload goes in txn_data, free running */
  ulong                  txn_next;        /* the stream the next message tries first, round robin */
  fd_yucacl_txn_t        txn_queue[ FD_YUCACL_TXN_QUEUE_DEPTH ];
  uchar                  txn_pb[ FD_YUCACL_TXN_MSG_MAX ];
  uchar                  txn_data[ FD_YUCACL_TXN_QUEUE_BYTES ]; /* the payloads, each contiguous; never zeroed */

  /* The slot reports (fd_yucacl_report.c) */
  fd_yucacl_slot_t       slot_rx;         /* during_frag's copy */
  fd_yucacl_report_t     report[ FD_YUCACL_REPORT_MAX ];
  ulong                  report_head;
  ulong                  report_cnt;
  ulong volatile const * bundle_metrics;  /* the bundle tile's metrics, NULL without it */
  ulong volatile const * execle_metrics[ FD_YUCACL_IN_MAX ]; /* each execle tile's */
  ulong                  execle_cnt;

  /* The block (fd_yucacl_batch.c) */
  ulong *             status;            /* the status word, NULL without pack (a test) */
  ulong *             gen;               /* the ownership generation */
  ushort              ownership_gen;     /* stamped on the transactions handed to verify */
  int                 gen_retired;       /* ownership_gen asked pack to retire the older ones and no builder took the block since */
  ushort              scheduler_gen_last;
  fd_yucacl_out_t     verify_out;        /* yucacl_verify */
  fd_yucacl_pending_t pending[ FD_YUCACL_PENDING_MAX ];
  ulong               pending_head;
  ulong               pending_cnt;

  /* Results from pack, execle and motor */
  uchar              in_kind[ FD_YUCACL_IN_MAX ]; /* FD_YUCACL_IN_KIND_*, by polled in */
  fd_wksp_t *        result_in_mem   [ FD_YUCACL_IN_MAX ];
  ulong              result_in_chunk0[ FD_YUCACL_IN_MAX ];
  ulong              result_in_wmark [ FD_YUCACL_IN_MAX ];
  fd_yucacl_result_t result_rx;           /* during_frag's copy */
  int                result_rx_ok;
  ulong              result_held_seq  [ FD_YUCACL_IN_MAX ]; /* the frag held in the link (fd_yucacl_result_hold), ULONG_MAX if none */
  long               result_held_since[ FD_YUCACL_IN_MAX ];
  ulong              result_queue_peak; /* the most results a session's queue held since the last leader slot began */
  ulong              in_cnt;            /* polled ins */
  fd_frag_meta_t const * result_in_mcache[ FD_YUCACL_IN_MAX ]; /* NULL for bundle_yucacl */
  uchar              result_in_src [ FD_YUCACL_IN_MAX ]; /* FD_YUCACL_SRC_* */
  ulong              result_in_seq [ FD_YUCACL_IN_MAX ]; /* the next frag the tile reads */
  double             tick_per_ns;

  /* The leader's order of the answers (fd_yucacl_order.c) */
  uint               ord_next;          /* the smallest answer number not read yet */
  ulong              ord_seen[ FD_YUCACL_ORD_WINDOW/64UL ]; /* the numbers read past it */
  ulong              ord_held_seq  [ FD_YUCACL_IN_MAX ]; /* the COMMITTED held for an earlier answer, ULONG_MAX if none */
  long               ord_held_since[ FD_YUCACL_IN_MAX ];
  uchar              result_pb[ FD_YUCACL_RESULT_MSG_MAX ];

  fd_rng_t rng[1];              /* the reconnect backoffs' jitter */

  /* Waker */
  ulong   waker_client_idx;
  ulong * waker_fseq;
  int     epoll_fd;            /* the tile's inner epoll set, its sessions' sockets */
  int     epoll_poll;          /* performance mode: the tile polls epoll_fd itself, the waker never wakes it */
  long    epoll_poll_next;     /* tickcount */
  long    epoll_poll_ticks;
  long    next_step_deadline;
  ulong   restep_mask;         /* the sessions the last step made progress on: they step again at once */
  int     result_step_due;     /* results were queued since the last step: one step once the result links are drained */
  long    block_poll_deadline; /* after_credit polls pack and gossip again, LONG_MAX if it waits for neither */

  fd_clock_tile_t clock[1];

  /* Observability */
  fd_yucacl_ingress_t ingress[ FD_YUCACL_INGRESS_CNT ]; /* by slot, fd_yucacl_ingress.c */
  long                no_session_ts;    /* the start of the stretch with no healthy session, or its last warning; 0 while one is healthy */

  fd_yucacl_metrics_t metrics;
};

typedef struct fd_yucacl_tile fd_yucacl_tile_t;

FD_PROTOTYPES_BEGIN

/* fd_yucacl_now returns wallclock nanoseconds from the tile's
   fd_clock.  Defined by the tile (a test defines its own clock). */

long
fd_yucacl_now( fd_yucacl_tile_t const * ctx );

extern fd_grpc_client_callbacks_t fd_yucacl_grpc_callbacks;

/* fd_yucacl_fail asks the client step to close the session's
   connection for reason, a FD_METRICS_ENUM_YUCACL_DISCONNECT_V_*_IDX (a
   gRPC callback cannot reset the client it runs in).  The first reason
   wins. */

static inline void
fd_yucacl_fail( fd_yucacl_session_t * sess,
                int                   reason ) {
  if( sess->reset_reason<0 ) sess->reset_reason = reason;
}

/* fd_yucacl_client_step drives each session of drive_mask (bit i the
   session i): connect, poll the socket, authenticate, heartbeat, answer
   pings, poll the config, and close and back off on failure; then
   refreshes the active session.  Returns the sessions it made progress
   on, as a mask.  Does nothing while halted or disabled. */

ulong
fd_yucacl_client_step( fd_yucacl_tile_t * ctx,
                       ulong              drive_mask );

/* fd_yucacl_client_next_deadline returns when fd_yucacl_client_step
   next needs to run absent an fd event: the earliest of each session's
   reconnect, silence deadline, call deadline, next heartbeat or config
   poll; LONG_MAX while halted or disabled. */

long
fd_yucacl_client_next_deadline( fd_yucacl_tile_t const * ctx,
                                long                     now );

/* fd_yucacl_client_keyswitch follows the tile's identity keyswitch
   (see fd_yucacl_client.c).  Called from housekeeping. */

void
fd_yucacl_client_keyswitch( fd_yucacl_tile_t * ctx );

/* fd_yucacl_client_init sets up what the tile's state needs beyond
   zero: the metrics histograms. */

void
fd_yucacl_client_init( fd_yucacl_tile_t * ctx );

/* fd_yucacl_metrics_write writes the tile's metrics (its
   metrics_write) */

void
fd_yucacl_metrics_write( fd_yucacl_tile_t * ctx );

/* fd_yucacl_client_housekeeping: the keyswitch, a set-yucacl request
   (fd_yucacl_client_ctl), the slots' ingress (fd_yucacl_ingress_poll),
   and the warning while no session is healthy
   (fd_yucacl_no_session_log). */

void
fd_yucacl_client_housekeeping( fd_yucacl_tile_t * ctx );

/* fd_yucacl_no_session_log warns once FD_YUCACL_NO_SESSION_LOG_NS
   passed with no healthy session, and again each
   FD_YUCACL_NO_SESSION_LOG_NS while none is; never while disabled
   (set-yucacl).  Returns 1 if it warned. */

int
fd_yucacl_no_session_log( fd_yucacl_tile_t * ctx,
                          long               now );

/* fd_yucacl_ingress_leader: a leader state named slot, ending at
   slot_end_ns, owned by a builder or not.  fd_yucacl_ingress_disown:
   slot is no builder's from now (one that ended by now was owned to its
   end).  fd_yucacl_ingress_reclaim: pack took slot back before its end
   (HealthyLeaderSlot counts it Reclaimed).  fd_yucacl_ingress_batch: a
   batch of txn_cnt transactions for
   slot, its message arrived at rx_ns, was queued for verify.
   fd_yucacl_ingress_poll counts the slots that ended (HealthyLeaderSlot,
   those a builder owned to their end) and those past their retention
   (SlotIngress).
   fd_yucacl_ingress_current returns the CurrentSlotIngress value of the
   leader state's slot. */

void
fd_yucacl_ingress_leader( fd_yucacl_tile_t * ctx,
                          ulong              slot,
                          long               slot_end_ns,
                          int                owned );

void
fd_yucacl_ingress_disown( fd_yucacl_tile_t * ctx,
                          ulong              slot,
                          long               now );

void
fd_yucacl_ingress_reclaim( fd_yucacl_tile_t * ctx,
                           ulong              slot );

void
fd_yucacl_ingress_batch( fd_yucacl_tile_t * ctx,
                         ulong              slot,
                         long               rx_ns,
                         ulong              txn_cnt );

void
fd_yucacl_ingress_poll( fd_yucacl_tile_t * ctx,
                        long               now );

FD_FN_PURE ulong
fd_yucacl_ingress_current( fd_yucacl_tile_t const * ctx );

/* fd_yucacl_client_ctl applies a set-yucacl or get-yucacl request
   waiting on the tile's control, if any (see fd_yucacl_client.c).
   Called from fd_yucacl_client_housekeeping. */

void
fd_yucacl_client_ctl( fd_yucacl_tile_t * ctx );

/* fd_yucacl_client_leader_state takes state, the latest from pack,
   published at tickcount pub_ticks (0 if unknown), and sends it at once
   to the session its slot belongs to if its slot is new
   (fd_yucacl_client.c). */

void
fd_yucacl_client_leader_state( fd_yucacl_tile_t *               ctx,
                               fd_yucacl_leader_state_t const * state,
                               long                             pub_ticks );

/* fd_yucacl_session_state returns the FD_YUCACL_STATE_* of sess. */

FD_FN_PURE ulong
fd_yucacl_session_state( fd_yucacl_session_t const * sess );

/* fd_yucacl_client_config returns the active session's config, NULL if
   no session is active.  An active session is healthy: its config came
   on its connection. */

FD_FN_PURE yuca_types_YucaConfig const *
fd_yucacl_client_config( fd_yucacl_tile_t const * ctx );

/* fd_yucacl_fanout publishes what cfg, the active session's config
   (NULL if none), drives, when it changed: the TPU gossip advertises
   (yucacl_gossip) and the shred receivers (yucacl_shred).  The TPU is the
   active builder's; with none active it stays the last one's for
   FD_YUCACL_TPU_GRACE_NS, so a switch between builders (one turns
   standby, the other active) does not flip the advert, then goes back
   to this validator's (at once while disabled).  An invalid or incomplete TPU in cfg keeps the
   advert if it came from the same session (cfg is that session's
   config), else it is as no active session.  The shred receivers are
   cfg's, none without.  Publishes at
   most one frag to each link.  Returns 1 if it published. */

int
fd_yucacl_fanout( fd_yucacl_tile_t *            ctx,
                  yuca_types_YucaConfig const * cfg,
                  long                          now,
                  fd_stem_context_t *           stem );

/* fd_yucacl_fanout_deadline returns when the TPU grace ends, LONG_MAX
   if none runs. */

FD_FN_PURE long
fd_yucacl_fanout_deadline( fd_yucacl_tile_t const * ctx );

/* fd_yucacl_tpu_advert returns an FD_YUCACL_ADVERT_*.  A builder's TPU
   is taken once gossip read its frag (its fseq of yucacl_gossip): no
   active session leaves it pending until then, as gossip may still take
   it while the grace runs (a release keeps the pending gossip
   handoff). */

FD_FN_PURE ulong
fd_yucacl_tpu_advert( fd_yucacl_tile_t const * ctx );

/* fd_yucacl_bundle_push takes a bundle the bundle tile teed: dropped
   if malformed or no session is active, else queued for the active
   session's step, evicting the oldest from a full queue.  What waits
   stays queued through a switch, for the next active session. */

void
fd_yucacl_bundle_push( fd_yucacl_tile_t *         ctx,
                       fd_yucacl_bundle_t const * bundle );

/* fd_yucacl_bundle_step, while sess is live, opens one of its due
   ForwardBundles streams if its client can start one, and, if sess is
   the active session, writes the queued bundles in order while one of
   its streams takes them whole.  Returns 1 if it did something. */

int
fd_yucacl_bundle_step( fd_yucacl_session_t * sess,
                       long                  now );

/* fd_yucacl_txn_wanted returns 1 if a transaction of the leader's own
   that dedup just passed is to be read (before_frag, nothing of the
   frag read yet): it came in a leader window of the active builder,
   and that builder takes a copy.  In a window no builder can take one
   of, it counts the frag, a vote or not, and returns 0; outside a
   window it returns 0.  fd_yucacl_txn_push takes the
   frag (a fd_txn_m_t with its fd_txn_t, sz bytes): a simple vote and
   one over FD_YUCACL_TXN_SZ_MAX bytes are dropped, counted, the rest
   queued, the oldest evicted from a full queue.  fd_yucacl_txn_step
   writes the queue to sess, the active session, in order, while one of
   its ForwardBundles streams takes a message whole; returns 1 if it
   wrote one.  fd_yucacl_txn_flush drops what waits, counted, and ends
   the window: the active session changed.  fd_yucacl_txn_step_due
   returns 1 if the
   transactions queued since the last step should go now: dedup_resolv
   has no frag to read, or a full message waits.

   fd_yucacl_txn_window follows the leader state of slot, ending at
   slot_end_ns (0 if unknown), owned by the active builder or not: a
   slot owned opens the window, or keeps it open, to its end, and, but
   for the last slot of its leader window (slot%4==3, as pack counts
   its rotation), FD_YUCACL_TXN_WINDOW_GAP_NS more for the next slot's
   first state; one not owned, or of unknown end, ends it.
   fd_yucacl_txn_next_leader follows replay's next leader message (the
   slot replay reset to, and this validator's next leader slot,
   ULONG_MAX if none): when the next leader slot is at most
   FD_YUCACL_FWD_LEAD_SLOTS past the reset slot (as a stock Agave leader
   holds its flow from then) and opens a leader window this tile has no
   leader state of yet, it opens the window, while the active session
   holds the block, or keeps it open, for FD_YUCACL_TXN_EARLY_SLOT_NS
   per slot to the next leader slot and one more; each message moves it
   on, and that slot's first leader state then replaces it.
   fd_yucacl_txn_window_step ends the window once now is past its end,
   and fd_yucacl_txn_deadline returns that end, LONG_MAX outside one.
   A window that ends drops what still waits, counted (WINDOW_ENDED). */

int
fd_yucacl_txn_wanted( fd_yucacl_tile_t * ctx );

void
fd_yucacl_txn_window( fd_yucacl_tile_t * ctx,
                      ulong              slot,
                      long               slot_end_ns,
                      int                owned );

void
fd_yucacl_txn_next_leader( fd_yucacl_tile_t * ctx,
                           ulong              reset_slot,
                           ulong              next_leader_slot,
                           long               now );

void
fd_yucacl_txn_window_step( fd_yucacl_tile_t * ctx,
                           long               now );

FD_FN_PURE long
fd_yucacl_txn_deadline( fd_yucacl_tile_t const * ctx );

void
fd_yucacl_txn_push( fd_yucacl_tile_t * ctx,
                    fd_txn_m_t const * txnm,
                    ulong              sz );

int
fd_yucacl_txn_step( fd_yucacl_session_t * sess,
                    long                  now );

void
fd_yucacl_txn_flush( fd_yucacl_tile_t * ctx );

FD_FN_PURE int
fd_yucacl_txn_step_due( fd_yucacl_tile_t const * ctx );

/* fd_yucacl_report_open marks the start of leader slot slot, as its
   first leader state comes: the tile's own counts from here are the
   slot's.  fd_yucacl_report_slot takes pack's counts of a leader slot
   it closed (now): if a builder owned the slot to its end, its report
   is queued for FD_YUCACL_REPORT_DELAY_NS later.
   fd_yucacl_report_step writes the reports due, in order, each on the
   scheduler stream of the session that owned its slot (the step that
   follows flushes it); one whose stream does not take it now is tried
   again FD_YUCACL_REPORT_RETRY_NS later, and one whose session closed
   or does not take reports is dropped, counted, whatever the sessions
   do: a report due never waits for one.  fd_yucacl_report_deadline
   returns when the next report is due, LONG_MAX if none waits. */

void
fd_yucacl_report_open( fd_yucacl_tile_t * ctx,
                       ulong              slot );

void
fd_yucacl_report_slot( fd_yucacl_tile_t *       ctx,
                       fd_yucacl_slot_t const * slot,
                       long                     now );

void
fd_yucacl_report_step( fd_yucacl_tile_t * ctx,
                       long               now );

FD_FN_PURE long
fd_yucacl_report_deadline( fd_yucacl_tile_t const * ctx );

/* fd_yucacl_result_session returns the session of scheduler_gen gen,
   NULL if none has it (its connection closed since) */

fd_yucacl_session_t *
fd_yucacl_result_session( fd_yucacl_tile_t * ctx,
                          ushort             gen );

/* fd_yucacl_bundle_deadline returns when a closed ForwardBundles stream
   of a live session opens again, LONG_MAX if none waits past now. */

FD_FN_PURE long
fd_yucacl_bundle_deadline( fd_yucacl_tile_t const * ctx,
                           long                     now );

/* fd_yucacl_bundle_close forgets the streams of sess's connection, which
   closed (the gRPC client frees them without a callback). */

void
fd_yucacl_bundle_close( fd_yucacl_session_t * sess );

/* The gRPC callbacks of the ForwardBundles streams, request_ctx
   FD_YUCACL_REQ_BUNDLE+i: the builder's ForwardBundlesAck, and the end
   of the stream, which takes nothing else with it. */

void
fd_yucacl_bundle_rx_msg( fd_yucacl_session_t * sess,
                         ulong                 request_ctx,
                         uchar const *         protobuf,
                         ulong                 protobuf_sz );

void
fd_yucacl_bundle_rx_end( fd_yucacl_session_t *       sess,
                         ulong                       request_ctx,
                         fd_grpc_resp_hdrs_t const * resp );

/* fd_yucacl_batch_rx takes the MultipleAtomicTxnBatch of a
   SchedulerResponse (msg, sz bytes) from sess, its message arriving at
   now: each AtomicTxnBatch is checked, then queued for verify or
   answered (fd_yucacl_batch.c).  A message that does not decode, or of
   more than FD_YUCACL_BATCH_MSG_MAX batches, is dropped whole (counted
   malformed). */

void
fd_yucacl_batch_rx( fd_yucacl_session_t * sess,
                    uchar const *         msg,
                    ulong                 sz,
                    long                  now );

/* fd_yucacl_batch_drain hands queued transactions to verify, whole
   batches, at most FD_YUCACL_DRAIN_MAX, while the tile owns the block.
   A batch of a builder no longer active is dropped.  Returns 1 if it did
   something. */

int
fd_yucacl_batch_drain( fd_yucacl_tile_t *  ctx,
                       fd_stem_context_t * stem );

/* fd_yucacl_block_release starts giving the block back: the active
   session changed or went away.  Called from fd_yucacl_refresh_active. */

void
fd_yucacl_block_release( fd_yucacl_tile_t * ctx );

/* fd_yucacl_block_own moves the status word toward who should own the
   block: the active session if any, else pack.  Returns 1 while it
   waits for pack (or gossip) to move on. */

int
fd_yucacl_block_own( fd_yucacl_tile_t * ctx );

/* fd_yucacl_block_new_identity gives both sessions a new
   scheduler_gen, dropping the results owed to their old builder, and
   the block a new ownership generation (set-identity). */

void
fd_yucacl_block_new_identity( fd_yucacl_tile_t * ctx );

/* fd_yucacl_session_new_gen gives sess a new scheduler_gen, dropping
   the results owed to its builder: the builder changed, or the client
   was disabled. */

void
fd_yucacl_session_new_gen( fd_yucacl_session_t * sess );

/* fd_yucacl_block_init sets the status word and generation at boot */

void
fd_yucacl_block_init( fd_yucacl_tile_t * ctx );

/* fd_yucacl_result_enqueue queues res for the session it answers (by
   scheduler_gen), unless the queue holds it already.  Dropped (counted)
   if no session has that generation or its queue is full; a full
   queue, while the session's scheduler stream is open, also closes the
   session (ResultDropped): the builder must not go on as if every batch
   it sent will be answered. */

void
fd_yucacl_result_enqueue( fd_yucacl_tile_t *         ctx,
                          fd_yucacl_result_t const * res );

/* fd_yucacl_result_hold returns -1 if the result frag at seq of polled
   in in_idx, for the session of scheduler_gen gen, should stay in its
   link (before_frag): its session's queue is full while its scheduler
   stream is open, so pack, which keeps its credit on pack_yucacl from the
   tile's fseq, stops publishing rather than the tile dropping.  Not past
   FD_YUCACL_RESULT_HOLD_NS for a frag: a builder that takes no result
   for that long gets the frag dropped, and the session closed
   (ResultDropped).  Else 0. */

int
fd_yucacl_result_hold( fd_yucacl_tile_t * ctx,
                       ulong              in_idx,
                       ulong              seq,
                       ushort             gen );

/* fd_yucacl_order_hold returns -1 if the result frag at seq of polled in
   in_idx, of sig, is a COMMITTED to leave in its link until the tile
   read every earlier answer; else 0, after closing the session it
   answers if those answers were lost (fd_yucacl_order.c). */

int
fd_yucacl_order_hold( fd_yucacl_tile_t * ctx,
                      ulong              in_idx,
                      ulong              seq,
                      ulong              sig );

/* fd_yucacl_order_read follows the tile reading the frag at seq of
   polled in in_idx (after_frag): the next seq of the link, and for a
   result its answer number and its lag from tspub. */

void
fd_yucacl_order_read( fd_yucacl_tile_t * ctx,
                      ulong              in_idx,
                      ulong              seq,
                      ulong              sig,
                      ulong              tspub );

/* fd_yucacl_order_drained returns 1 if no result link has a frag the
   tile can read now: a frag held in its link (fd_yucacl_order_hold,
   fd_yucacl_result_hold) waits anyway, and a link overrun since its
   last read counts as drained (fd_yucacl_order.c). */

int
fd_yucacl_order_drained( fd_yucacl_tile_t const * ctx );

/* fd_yucacl_residence_stamp records when the message of batch seq_id of
   sess arrived */

static inline void
fd_yucacl_residence_stamp( fd_yucacl_session_t * sess,
                           uint                  seq_id,
                           long                  rx_ns ) {
  fd_yucacl_residence_t * r = &sess->residence[ seq_id & (FD_YUCACL_RESIDENCE_CNT-1UL) ];
  r->rx_ns         = rx_ns;
  r->seq_id        = seq_id;
  r->scheduler_gen = sess->scheduler_gen;
}

/* fd_yucacl_results_encode writes to buf the SchedulerMessage carrying,
   as a MultipleAtomicTxnBatchResult, the first cnt (at most
   FD_YUCACL_RESULTS_PER_MSG) results queued on sess, their residence
   measured to now.  Returns its size, or 0, nothing written, if it
   takes over buf_sz bytes. */

ulong
fd_yucacl_results_encode( fd_yucacl_session_t const * sess,
                          ulong                       cnt,
                          long                        now,
                          uchar *                     buf,
                          ulong                       buf_sz );

/* fd_yucacl_results_send sends sess the results it is owed, one message
   if its scheduler stream takes it whole now.  Returns 1 if it sent. */

int
fd_yucacl_results_send( fd_yucacl_session_t * sess,
                        long                  now );

FD_PROTOTYPES_END

#endif /* HEADER_fd_src_disco_yucacl_fd_yucacl_private_h */
