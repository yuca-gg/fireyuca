/* fd_yucacl_client.c drives the sessions with the builders, and picks
   the active one (see fd_yucacl_private.h). */

#define _GNU_SOURCE
#include "fd_yucacl_private.h"
#include "../keyguard/fd_keyguard.h"
#include "../../waltz/http/fd_url.h" /* fd_url_unescape */
#include "../../waltz/h2/fd_h2_conn.h"
#include "../../waltz/grpc/fd_grpc_client_private.h" /* stream_cnt */
#include "../metrics/fd_metrics.h"
#include "../../third_party/nanopb/pb_decode.h"
#include "../../util/net/fd_ip4.h"

#include <errno.h>
#include <poll.h>
#include <unistd.h> /* close */
#include <sys/socket.h>
#include <netinet/in.h>
#include <linux/tcp.h> /* struct tcp_info with tcpi_min_rtt, which older glibc headers lack; IPPROTO_TCP is SOL_TCP */

static char const path_challenge[] = "/yuca_api.YucaApi/GetAuthChallenge";
static char const path_config   [] = "/yuca_api.YucaApi/GetBuilderConfig";
static char const path_stream   [] = "/yuca_api.YucaApi/InitSchedulerStream";

static char const * const disconnect_str[ FD_METRICS_ENUM_YUCACL_DISCONNECT_CNT ] = {
  "the TCP connect failed",
  "the connection broke",
  "no BuilderHeartBeat for 6 s",
  "a call got no answer in 5 s",
  "the authentication failed",
  "the builder ended the session",
  "the validator identity is switching",
  "set-yucacl closed it",
  "a result owed to the builder was dropped",
  "an answer before a COMMITTED never came"
};

static char const * const session_str[ FD_YUCACL_SESSION_MAX ] = { "primary", "secondary" };

#define FD_YUCACL_BUILDER_FMT      "%s builder " FD_IP4_ADDR_FMT ":%hu"
#define FD_YUCACL_BUILDER_ARGS( s ) session_str[ (s)->idx ], FD_IP4_ADDR_FMT_ARGS( (s)->builder_ip4 ), fd_ushort_bswap( (s)->builder_port )

static void
fd_yucacl_refresh_active( fd_yucacl_tile_t * ctx );

static void
fd_yucacl_auth_fail( fd_yucacl_session_t * sess ) {
  sess->tile->metrics.auth[ FD_METRICS_ENUM_YUCACL_OUTCOME_V_FAIL_IDX ]++;
  fd_yucacl_fail( sess, FD_METRICS_ENUM_YUCACL_DISCONNECT_V_AUTH_FAIL_IDX );
}

/* fd_yucacl_close closes the connection for reason, forgets the
   session, and waits [1/2,1) of the backoff before the next connect.
   The backoff doubles with each close until a session goes live.  A
   keyswitch is no failure: it leaves the backoff, the unhalt
   reconnects; nor is a set-yucacl, which connects again at once if it
   does.  The session is no longer healthy: the active session is
   refreshed at once.  Its queued results go too (SessionClosed), for
   any reason: a result only answers batches of its own connection.  So
   the session takes a new scheduler_gen: a result for the closed
   connection's batches, coming later, is dropped (Stale), never queued
   for the next one. */

static void
fd_yucacl_close( fd_yucacl_session_t * sess,
                 int                   reason,
                 long                  now ) {
  fd_yucacl_tile_t * ctx = sess->tile;
  if( FD_UNLIKELY( 0!=close( sess->tcp_sock ) ) ) FD_LOG_ERR(( "close(tcp_sock=%i) failed (%i-%s)", sess->tcp_sock, errno, fd_io_strerror( errno ) ));
  sess->tcp_sock           = -1;
  sess->tcp_sock_connected = 0;
  sess->sock_in_epoll      = 0;
  sess->epoll_out_armed    = 0;
  sess->reset_reason       = -1;
  ctx->metrics.disconnect       [ sess->idx ]++;
  ctx->metrics.disconnect_reason[ reason    ]++;
  if( sess->live ) ctx->metrics.stream_transition[ FD_METRICS_ENUM_YUCACL_TRANSITION_V_DOWN_IDX ]++;

  sess->stream         = NULL;
  sess->challenge_wait = 0;
  sess->proof_ready    = 0;
  sess->live           = 0;
  sess->config_wait    = 0;
  sess->config_ok      = 0;
  sess->standby        = 0;
  sess->caps           = 0UL;
  sess->pong_pending   = 0;
  memset( sess->rtt, 0, sizeof(fd_rtt_estimate_t) ); /* the RTT gauges are this connection's */
  fd_yucacl_bundle_close( sess );
  fd_grpc_client_reset( sess->grpc_client );
  ctx->metrics.result_dropped[ FD_METRICS_ENUM_YUCACL_RESULT_DROP_V_SESSION_CLOSED_IDX ] += sess->result_cnt;
  sess->result_head = 0UL;
  sess->result_cnt  = 0UL;
  fd_yucacl_session_new_gen( sess );

  if( reason==FD_METRICS_ENUM_YUCACL_DISCONNECT_V_KEYSWITCH_IDX || reason==FD_METRICS_ENUM_YUCACL_DISCONNECT_V_CONTROL_IDX ) {
    FD_LOG_NOTICE(( "yucacl: disconnected from the " FD_YUCACL_BUILDER_FMT ": %s", FD_YUCACL_BUILDER_ARGS( sess ), disconnect_str[ reason ] ));
  } else {
    long wait = FD_YUCACL_BACKOFF_NS<<sess->backoff_lg;
    sess->backoff_until = now + wait/2L + (long)fd_rng_ulong_roll( ctx->rng, (ulong)( wait/2L ) );
    sess->backoff_lg    = fd_uint_min( sess->backoff_lg+1U, FD_YUCACL_BACKOFF_LG_MAX );
    FD_LOG_WARNING(( "yucacl: disconnected from the " FD_YUCACL_BUILDER_FMT ": %s; reconnecting in %.3f s",
                     FD_YUCACL_BUILDER_ARGS( sess ), disconnect_str[ reason ], (double)( sess->backoff_until-now )/1e9 ));
  }

  fd_yucacl_refresh_active( ctx );
}

static void
fd_yucacl_connect( fd_yucacl_session_t * sess,
                   long                  now ) {
  int sock = socket( AF_INET, SOCK_STREAM|SOCK_CLOEXEC|SOCK_NONBLOCK, 0 );
  if( FD_UNLIKELY( sock<0 ) ) FD_LOG_ERR(( "socket(AF_INET,SOCK_STREAM|SOCK_CLOEXEC|SOCK_NONBLOCK,0) failed (%i-%s)", errno, fd_io_strerror( errno ) ));
  int nodelay = 1;
  if( FD_UNLIKELY( 0!=setsockopt( sock, IPPROTO_TCP, TCP_NODELAY, &nodelay, sizeof(int) ) ) ) {
    FD_LOG_ERR(( "setsockopt(IPPROTO_TCP,TCP_NODELAY) failed (%i-%s)", errno, fd_io_strerror( errno ) ));
  }
  /* The kernel receive timestamp of each read (RxWakeDelayNanos) */
  int timestamps = 1;
  if( FD_UNLIKELY( 0!=setsockopt( sock, SOL_SOCKET, SO_TIMESTAMPNS, &timestamps, sizeof(int) ) ) ) {
    FD_LOG_ERR(( "setsockopt(SOL_SOCKET,SO_TIMESTAMPNS) failed (%i-%s)", errno, fd_io_strerror( errno ) ));
  }
  sess->tcp_sock = sock;
  sess->last_rx  = now; /* the connect, the handshake and the proof get 6 s */
  fd_keepalive_init( sess->keepalive, sess->tile->rng, FD_YUCACL_PING_NS, FD_YUCACL_PING_NS, now );

  struct sockaddr_in addr = {
    .sin_family      = AF_INET,
    .sin_addr.s_addr = sess->builder_ip4,
    .sin_port        = sess->builder_port
  };
  if( FD_UNLIKELY( 0!=connect( sock, fd_type_pun_const( &addr ), sizeof(addr) ) && errno!=EINPROGRESS ) ) {
    FD_LOG_INFO(( "yucacl: connect to the " FD_YUCACL_BUILDER_FMT " failed (%i-%s)", FD_YUCACL_BUILDER_ARGS( sess ), errno, fd_io_strerror( errno ) ));
    fd_yucacl_close( sess, FD_METRICS_ENUM_YUCACL_DISCONNECT_V_CONNECT_FAIL_IDX, now );
  }
}

/* fd_yucacl_request starts the unary call path, answered within
   FD_YUCACL_REQUEST_NS.  Both calls take an empty message (no bytes),
   encoded here as a ConfigRequest.  Returns 1 if the call started. */

static int
fd_yucacl_request( fd_yucacl_session_t * sess,
                   char const *          path,
                   ulong                 path_len,
                   ulong                 request_ctx,
                   long                  now ) {
  yuca_api_ConfigRequest const empty = yuca_api_ConfigRequest_init_zero;
  fd_grpc_h2_stream_t * s = fd_grpc_client_request_start( sess->grpc_client, path, path_len, request_ctx,
                                                          &yuca_api_ConfigRequest_msg, &empty, NULL, 0UL, 0 );
  if( FD_UNLIKELY( !s ) ) return 0;
  fd_grpc_client_deadline_set( s, FD_GRPC_DEADLINE_RX_END, now+FD_YUCACL_REQUEST_NS );
  return 1;
}

/* fd_yucacl_leader_state_drop forgets the kept leader state, counted,
   if its slot ended over FD_YUCACL_LEADER_STATE_GRACE_NS before now.
   Returns 1 if it did. */

static int
fd_yucacl_leader_state_drop( fd_yucacl_tile_t * ctx,
                             long               now ) {
  fd_yucacl_leader_state_t const * state = &ctx->leader_state;
  if( FD_LIKELY( !state->slot_end_ns || fd_long_sat_add( state->slot_end_ns, FD_YUCACL_LEADER_STATE_GRACE_NS )>now ) ) return 0;
  FD_LOG_WARNING(( "yucacl: dropping the leader state of slot %lu (slot_end_ns %ld, now %ld): its slot is over",
                   state->slot, state->slot_end_ns, now ));
  ctx->metrics.leader_state[ FD_METRICS_ENUM_YUCACL_LEADER_STATE_V_EXPIRED_IDX ]++;
  ctx->leader_state   = (fd_yucacl_leader_state_t){ .slot = ULONG_MAX };
  ctx->leader_owned   = 0;
  ctx->leader_pending = 0;
  return 1;
}

/* fd_yucacl_leader_state_send sends the kept leader state as a
   LeaderState on the scheduler stream of the active session, the one
   its slot belongs to (the caller checks leader_owned), its
   slot_remaining_ns measured now: a duration, so the builder needs no
   clock of ours, 0 once the slot is over, at most
   FD_YUCACL_SLOT_REMAINING_MAX_NS (an Alpenglow window's last block can
   open with its 4 slots, 1.6 s, left).  A state
   fd_yucacl_leader_state_drop drops is never sent.  One that cannot go
   now (no stream, or its client busy) stays pending.  Returns 1 if it
   was sent. */

static int
fd_yucacl_leader_state_send( fd_yucacl_tile_t * ctx,
                             long               now ) {
  fd_yucacl_leader_state_t const * state = &ctx->leader_state;
  if( FD_UNLIKELY( fd_yucacl_leader_state_drop( ctx, now ) ) ) return 0;

  fd_yucacl_session_t * sess = ctx->active_idx!=ULONG_MAX ? &ctx->session[ ctx->active_idx ] : NULL;
  if( FD_UNLIKELY( !sess || !sess->stream || !sess->live ) ) {
    ctx->metrics.leader_state[ FD_METRICS_ENUM_YUCACL_LEADER_STATE_V_NO_STREAM_IDX ]++;
    return 0;
  }

  yuca_types_LeaderState ls = yuca_types_LeaderState_init_zero;
  ls.slot                     = state->slot;
  ls.slot_cu_budget_remaining = state->slot_cu_budget_remaining;
  if( FD_LIKELY( state->slot_end_ns ) ) {
    ls.has_slot_remaining_ns = 1;
    ls.slot_remaining_ns     = (ulong)fd_long_min( fd_long_max( state->slot_end_ns-now, 0L ), FD_YUCACL_SLOT_REMAINING_MAX_NS );
  }
  if( state->has_parent ) {
    static uchar const zero_block_id[ 32 ];
    ls.has_parent_slot     = 1;
    ls.parent_slot         = state->parent_slot;
    ls.has_parent_block_id = !fd_memeq( state->parent_block_id, zero_block_id, 32UL );
    if( ls.has_parent_block_id ) fd_memcpy( ls.parent_block_id, state->parent_block_id, 32UL );
  }
  /* whole: the message's init zeroes only the first member of the union */
  yuca_api_SchedulerMessage msg = yuca_api_SchedulerMessage_init_zero;
  msg.which_versioned_msg               = yuca_api_SchedulerMessage_v0_tag;
  msg.versioned_msg.v0.which_msg        = yuca_api_SchedulerMessageV0_leader_state_tag;
  msg.versioned_msg.v0.msg.leader_state = ls;

  if( FD_UNLIKELY( fd_grpc_client_stream_send_is_blocked( sess->grpc_client ) ||
                   !fd_grpc_client_stream_send_msg( sess->grpc_client, sess->stream, &yuca_api_SchedulerMessage_msg, &msg ) ) ) {
    ctx->metrics.leader_state[ FD_METRICS_ENUM_YUCACL_LEADER_STATE_V_BLOCKED_IDX ]++;
    return 0;
  }
  ctx->metrics.leader_state[ FD_METRICS_ENUM_YUCACL_LEADER_STATE_V_SENT_IDX ]++;
  ctx->leader_pending = 0;
  if( FD_UNLIKELY( ctx->leader_unsent ) ) {
    ctx->leader_unsent = 0;
    fd_histf_sample( ctx->metrics.leader_state_delay, (ulong)fd_long_max( fd_tickcount()-ctx->leader_pub_ticks, 0L ) );
  }
  return 1;
}

/* fd_yucacl_leader_disown: the slot under way is no builder's any more
   (the active session changed): the rest of it gets no LeaderState. */

static void
fd_yucacl_leader_disown( fd_yucacl_tile_t * ctx ) {
  if( FD_LIKELY( !ctx->leader_owned ) ) return;
  ctx->leader_owned   = 0;
  ctx->leader_pending = 0;
  fd_yucacl_ingress_disown( ctx, ctx->leader_state.slot, fd_yucacl_now( ctx ) );
}

/* fd_yucacl_client_leader_state: a slot belongs to the session active
   as its first state comes, if pack opened it in client mode in the
   ownership generation this tile is in (one before is the block of a
   builder no longer active: a switch pack had not taken yet); else to
   none, and its states go nowhere.  A later state of the slot not owned
   is pack taking the slot back (no batch for it in time,
   fd_pack_tile_yucacl.c) with the rest of its leader window: no more
   states go out for it, and the builder's batches for those slots are
   answered OUTSIDE_LEADER_SLOT (reclaim_until). */

void
fd_yucacl_client_leader_state( fd_yucacl_tile_t *               ctx,
                               fd_yucacl_leader_state_t const * state,
                               long                             pub_ticks ) {
  if( FD_UNLIKELY( state->slot==ULONG_MAX ) ) { /* pack never publishes one: forgotten */
    ctx->metrics.leader_state[ FD_METRICS_ENUM_YUCACL_LEADER_STATE_V_NOT_LEADER_IDX ]++;
    ctx->leader_state   = (fd_yucacl_leader_state_t){ .slot = ULONG_MAX };
    ctx->leader_owned   = 0;
    ctx->leader_pending = 0;
    return;
  }
  if( FD_UNLIKELY( ctx->leader_pending && !fd_yucacl_leader_state_eq( &ctx->leader_state, state ) ) ) {
    ctx->metrics.leader_state[ FD_METRICS_ENUM_YUCACL_LEADER_STATE_V_REPLACED_IDX ]++;
  }
  int new_slot  = state->slot!=ctx->leader_state.slot;
  int reclaimed = !new_slot && ctx->leader_owned && !state->owned;
  if( FD_UNLIKELY( reclaimed ) ) {
    ctx->leader_owned  = 0;
    ctx->reclaim_until = state->slot | 3UL;
    fd_yucacl_ingress_reclaim( ctx, state->slot );
    FD_LOG_NOTICE(( "yucacl: pack took back slot %lu and the rest of its leader window: no builder batch for it in time", state->slot ));
  }
  if( FD_UNLIKELY( new_slot ) ) {
    fd_histf_sample( ctx->metrics.result_queue_peak, ctx->result_queue_peak );
    ctx->result_queue_peak = 0UL;
    for( ulong i=0UL; i<ctx->session_cnt; i++ ) ctx->result_queue_peak = fd_ulong_max( ctx->result_queue_peak, ctx->session[ i ].result_cnt );
    ctx->leader_owned     = ctx->active_idx!=ULONG_MAX && state->owned && state->ownership_gen==ctx->ownership_gen;
    ctx->leader_pub_ticks = pub_ticks;
    ctx->leader_unsent    = ctx->leader_owned && pub_ticks;
  }
  fd_yucacl_ingress_leader( ctx, state->slot, state->slot_end_ns, ctx->leader_owned );
  fd_yucacl_txn_window( ctx, state->slot, state->slot_end_ns, ctx->leader_owned );
  if( FD_UNLIKELY( new_slot ) ) fd_yucacl_report_open( ctx, state->slot );
  ctx->leader_state   = *state;
  ctx->leader_pending = ctx->leader_owned;
  if( FD_UNLIKELY( !ctx->leader_owned ) ) {
    ctx->metrics.leader_state[ reclaimed ? FD_METRICS_ENUM_YUCACL_LEADER_STATE_V_RECLAIMED_IDX : FD_METRICS_ENUM_YUCACL_LEADER_STATE_V_NOT_OWNED_IDX ]++;
    return;
  }
  if( FD_UNLIKELY( new_slot ) ) fd_yucacl_leader_state_send( ctx, fd_yucacl_now( ctx ) );
}

/* fd_yucacl_session_step does the next thing the session owes, if the
   client can send it.  Returns 1 if it did something. */

static int
fd_yucacl_session_step( fd_yucacl_session_t * sess,
                        long                  now ) {
  fd_yucacl_tile_t * ctx    = sess->tile;
  fd_grpc_client_t * client = sess->grpc_client;
  if( FD_UNLIKELY( !fd_grpc_client_is_connected( client ) ) ) return 0;

  if( sess->stream && !fd_grpc_client_stream_send_is_blocked( client ) ) {
    yuca_api_SchedulerMessage msg = yuca_api_SchedulerMessage_init_zero;
    msg.which_versioned_msg = yuca_api_SchedulerMessage_v0_tag;
    if( sess->pong_pending ) {
      msg.versioned_msg.v0.which_msg   = yuca_api_SchedulerMessageV0_pong_tag;
      msg.versioned_msg.v0.msg.pong.id = sess->pong_id;
      int ok = fd_grpc_client_stream_send_msg( client, sess->stream, &yuca_api_SchedulerMessage_msg, &msg );
      ctx->metrics.pong_tx[ ok ? FD_METRICS_ENUM_YUCACL_OUTCOME_V_OK_IDX : FD_METRICS_ENUM_YUCACL_OUTCOME_V_FAIL_IDX ]++;
      if( FD_LIKELY( ok ) ) fd_histf_sample( ctx->metrics.pong_delay, (ulong)fd_long_max( now-sess->pong_rx_ns, 0L ) );
      sess->pong_pending = 0;
      return 1;
    }
    if( sess->live && now>=sess->next_heartbeat ) {
      msg.versioned_msg.v0.which_msg = yuca_api_SchedulerMessageV0_heart_beat_tag;
      msg.versioned_msg.v0.msg.heart_beat.time_sent_microseconds = (ulong)fd_long_max( now, 0L )/1000UL;
      int ok = fd_grpc_client_stream_send_msg( client, sess->stream, &yuca_api_SchedulerMessage_msg, &msg );
      ctx->metrics.heartbeat_tx[ ok ? FD_METRICS_ENUM_YUCACL_OUTCOME_V_OK_IDX : FD_METRICS_ENUM_YUCACL_OUTCOME_V_FAIL_IDX ]++;
      sess->next_heartbeat = now + FD_YUCACL_HEARTBEAT_NS;
      return 1;
    }
    if( sess->idx==ctx->active_idx && ctx->leader_pending && fd_yucacl_leader_state_send( ctx, now ) ) return 1;
    if( fd_yucacl_results_send( sess, now ) ) return 1;
  }

  if( fd_grpc_client_request_is_blocked( client ) ) return 0;

  if( !sess->stream && !sess->proof_ready && !sess->challenge_wait ) {
    sess->challenge_wait = fd_yucacl_request( sess, path_challenge, sizeof(path_challenge)-1UL, FD_YUCACL_REQ_CHALLENGE, now );
    return sess->challenge_wait;
  }

  if( sess->proof_ready ) {
    yuca_api_SchedulerMessage msg = yuca_api_SchedulerMessage_init_zero;
    msg.which_versioned_msg               = yuca_api_SchedulerMessage_v0_tag;
    msg.versioned_msg.v0.which_msg        = yuca_api_SchedulerMessageV0_auth_proof_tag;
    msg.versioned_msg.v0.msg.auth_proof   = sess->proof;
    sess->stream = fd_grpc_client_request_start( client, path_stream, sizeof(path_stream)-1UL, FD_YUCACL_REQ_STREAM,
                                                &yuca_api_SchedulerMessage_msg, &msg, NULL, 0UL, 1 );
    sess->proof_ready = !sess->stream;
    return !sess->proof_ready;
  }

  if( sess->live && !sess->config_wait && now>=sess->next_config ) {
    sess->config_wait = fd_yucacl_request( sess, path_config, sizeof(path_config)-1UL, FD_YUCACL_REQ_CONFIG, now );
    sess->next_config = now + FD_YUCACL_CONFIG_NS;
    return sess->config_wait;
  }

  return 0;
}

/* fd_yucacl_ping sends an HTTP/2 PING when one is due, after what the
   session sent (a frame in the tx buffer blocks the next message).
   One is in flight at a time: one never acknowledged stops the RTT
   measure of this connection, nothing else.  One that cannot go now
   (the handshake not done, the tx buffer full) is skipped to the next,
   so its deadline never stays in the past.  Returns 1 if it sent. */

static int
fd_yucacl_ping( fd_yucacl_session_t * sess,
                long                  now ) {
  fd_keepalive_t * ka = sess->keepalive;
  if( FD_LIKELY( !fd_keepalive_should_tx( ka, now ) ) ) return 0;
  fd_h2_conn_t * conn = fd_grpc_client_h2_conn( sess->grpc_client );
  if( FD_UNLIKELY( !fd_grpc_client_is_connected( sess->grpc_client ) || conn->flags ||
                   !fd_h2_tx_ping( conn, fd_grpc_client_rbuf_tx( sess->grpc_client ) ) ) ) {
    ka->ts_next_tx = now + fd_keepalive_interval_reload( sess->tile->rng, ka->interval );
    return 0;
  }
  fd_keepalive_tx( ka, sess->tile->rng, now );
  return 1;
}

/* fd_yucacl_session_drive drives one session: connect after the
   backoff, the silence, the TCP connect, the socket, a close a callback
   asked for, then what the session owes. */

static void
fd_yucacl_session_drive( fd_yucacl_session_t * sess,
                         long                  now,
                         int *                 charge_busy ) {
  fd_yucacl_tile_t * ctx = sess->tile;

  if( sess->tcp_sock<0 ) {
    if( now<sess->backoff_until ) return;
    fd_yucacl_connect( sess, now );
    *charge_busy = 1;
    return;
  }

  if( FD_UNLIKELY( now-sess->last_rx>=FD_YUCACL_SILENCE_NS ) ) {
    fd_yucacl_close( sess, FD_METRICS_ENUM_YUCACL_DISCONNECT_V_SILENCE_IDX, now );
    *charge_busy = 1;
    return;
  }

  if( !sess->tcp_sock_connected ) {
    struct pollfd pfd = { .fd = sess->tcp_sock, .events = POLLOUT };
    int n = fd_syscall_poll( &pfd, 1, 0 );
    if( FD_UNLIKELY( n<0 ) ) FD_LOG_ERR(( "fd_syscall_poll(tcp_sock) failed (%i-%s)", errno, fd_io_strerror( errno ) ));
    if( !n ) return;
    int       err    = 0;
    socklen_t err_sz = sizeof(err);
    if( FD_UNLIKELY( -1==getsockopt( sess->tcp_sock, SOL_SOCKET, SO_ERROR, &err, &err_sz ) ) ) err = errno;
    if( FD_UNLIKELY( err || ( pfd.revents & (POLLERR|POLLHUP) ) ) ) {
      FD_LOG_INFO(( "yucacl: connect to the " FD_YUCACL_BUILDER_FMT " failed (%i-%s)", FD_YUCACL_BUILDER_ARGS( sess ), err, fd_io_strerror( err ) ));
      fd_yucacl_close( sess, FD_METRICS_ENUM_YUCACL_DISCONNECT_V_CONNECT_FAIL_IDX, now );
      *charge_busy = 1;
      return;
    }
    sess->tcp_sock_connected = 1;
    ctx->metrics.connect[ sess->idx ]++;
    *charge_busy = 1;
  }

  if( FD_UNLIKELY( -1==fd_grpc_client_rxtx_socket( sess->grpc_client, sess->tcp_sock, now, charge_busy ) ) ) {
    fd_yucacl_close( sess, FD_METRICS_ENUM_YUCACL_DISCONNECT_V_IO_IDX, now );
    *charge_busy = 1;
    return;
  }
  if( FD_UNLIKELY( sess->reset_reason>=0 ) ) {
    fd_yucacl_close( sess, sess->reset_reason, now );
    *charge_busy = 1;
    return;
  }

  /* now is the start of the step, before the read: the wait of what it
     read, from the kernel's timestamp */
  long rx_ts = fd_grpc_client_rx_ts( sess->grpc_client );
  if( rx_ts ) fd_histf_sample( ctx->metrics.rx_wake, (ulong)fd_long_max( now-rx_ts, 0L ) );

  /* The callbacks of the read stamped what came with a later clock
     (pong_rx_ns, the residence stamps): what the step sends is measured
     from after the read */
  now = fd_yucacl_now( ctx );
  *charge_busy |= fd_yucacl_session_step( sess, now );
  *charge_busy |= fd_yucacl_bundle_step( sess, now );
  *charge_busy |= fd_yucacl_txn_step( sess, now );
  *charge_busy |= fd_yucacl_ping( sess, now );

  if( fd_grpc_client_tx_pending( sess->grpc_client ) &&
      FD_UNLIKELY( -1==fd_grpc_client_tx_flush_socket( sess->grpc_client, sess->tcp_sock ) ) ) {
    fd_yucacl_close( sess, FD_METRICS_ENUM_YUCACL_DISCONNECT_V_IO_IDX, now );
    *charge_busy = 1;
  }
}

ulong
fd_yucacl_client_step( fd_yucacl_tile_t * ctx,
                       ulong              drive_mask ) {
  long  now  = fd_yucacl_now( ctx );
  fd_yucacl_report_step( ctx, now ); /* first: a report due is the tile's deadline, with or without sessions */
  fd_yucacl_txn_window_step( ctx, now ); /* and so is the leader window's end */
  if( FD_UNLIKELY( ctx->halted || !ctx->enabled ) ) return 0UL;
  ulong busy = 0UL;
  for( ulong i=0UL; i<ctx->session_cnt; i++ ) {
    if( !( drive_mask & (1UL<<i) ) ) continue;
    int progress = 0;
    fd_yucacl_session_drive( &ctx->session[ i ], now, &progress );
    busy |= fd_ulong_if( progress, 1UL<<i, 0UL );
  }
  fd_yucacl_refresh_active( ctx );
  return busy;
}

long
fd_yucacl_client_next_deadline( fd_yucacl_tile_t const * ctx,
                                long                     now ) {
  if( FD_UNLIKELY( ctx->halted || !ctx->enabled ) ) return LONG_MAX;
  long deadline = LONG_MAX;
  for( ulong i=0UL; i<ctx->session_cnt; i++ ) {
    fd_yucacl_session_t const * sess = &ctx->session[ i ];
    if( sess->tcp_sock<0 ) {
      deadline = fd_long_min( deadline, fd_long_max( sess->backoff_until, now ) );
      continue;
    }
    deadline = fd_long_min( deadline, sess->last_rx + FD_YUCACL_SILENCE_NS );
    if( !sess->tcp_sock_connected ) continue;
    deadline = fd_long_min( deadline, fd_grpc_client_next_deadline( sess->grpc_client ) );
    if( !sess->keepalive->inflight ) deadline = fd_long_min( deadline, sess->keepalive->ts_next_tx );
    if( sess->live ) {
      deadline = fd_long_min( deadline, sess->next_heartbeat );
      if( !sess->config_wait ) deadline = fd_long_min( deadline, sess->next_config );
    }
  }
  return deadline;
}

/* fd_yucacl_client_keyswitch follows set-identity.  The admin tile
   requests SWITCH_PENDING of this tile with the other signers, waits
   for COMPLETED, only then switches the sign tile's key, and requests
   UNHALT_PENDING once the sign tile holds the new key.

   - SWITCH_PENDING: halt, close both sessions made under the old
     identity, forget the leader state (a slot of the old identity),
     and take the new identity.  Halted, no session is active
     (the halt comes first, so closing the active session never makes
     the other one active for the instant before it closes too), and
     the step neither connects nor runs a callback, so nothing is
     signed.  The only signature, fd_yucacl_on_challenge's, is
     synchronous inside the step, so none is in flight here; and the
     closed connections drop a challenge answer a builder already
     sent.
   - UNHALT_PENDING: resume, and connect both at the next step, without
     the backoff. */

void
fd_yucacl_client_keyswitch( fd_yucacl_tile_t * ctx ) {
  ulong state = fd_keyswitch_state_query( ctx->keyswitch );
  if( FD_UNLIKELY( state==FD_KEYSWITCH_STATE_SWITCH_PENDING ) ) {
    long now = fd_yucacl_now( ctx );
    ctx->halted = 1;
    for( ulong i=0UL; i<ctx->session_cnt; i++ ) {
      if( ctx->session[ i ].tcp_sock>=0 ) fd_yucacl_close( &ctx->session[ i ], FD_METRICS_ENUM_YUCACL_DISCONNECT_V_KEYSWITCH_IDX, now );
    }
    ctx->leader_state   = (fd_yucacl_leader_state_t){ .slot = ULONG_MAX }; /* a slot of the old identity */
    ctx->leader_owned   = 0;
    ctx->leader_pending = 0;
    fd_yucacl_block_new_identity( ctx ); /* the results and batches of the old one */
    fd_memcpy( ctx->identity, ctx->keyswitch->bytes, 32UL );
    fd_base58_encode_32( ctx->identity, NULL, ctx->identity_b58 );
    FD_LOG_NOTICE(( "yucacl: identity switching to %s, halted", ctx->identity_b58 ));
    fd_keyswitch_state( ctx->keyswitch, FD_KEYSWITCH_STATE_COMPLETED );
  } else if( FD_UNLIKELY( state==FD_KEYSWITCH_STATE_UNHALT_PENDING ) ) {
    long now = fd_yucacl_now( ctx );
    for( ulong i=0UL; i<ctx->session_cnt; i++ ) ctx->session[ i ].backoff_until = now;
    ctx->halted             = 0;
    ctx->next_step_deadline = 0L; /* step now */
    FD_LOG_NOTICE(( "yucacl: identity switched to %s, reconnecting", ctx->identity_b58 ));
    fd_keyswitch_state( ctx->keyswitch, FD_KEYSWITCH_STATE_COMPLETED );
  }
}

void
fd_yucacl_client_init( fd_yucacl_tile_t * ctx ) {
  for( ulong i=0UL; i<FD_YUCACL_SESSION_MAX; i++ ) {
    FD_TEST( fd_histf_join( fd_histf_new( ctx->metrics.heartbeat_delta[ i ], FD_MHIST_MIN( YUCACL, HEARTBEAT_ARRIVAL_DELTA_PRIMARY_NANOS ),
                                                                              FD_MHIST_MAX( YUCACL, HEARTBEAT_ARRIVAL_DELTA_PRIMARY_NANOS ) ) ) );
  }
  FD_TEST( fd_histf_join( fd_metrics_histf_new_ns( ctx->metrics.leader_state_delay, FD_MHIST_EDGES_NS( YUCACL, LEADER_STATE_DELAY_NANOS ) ) ) );
  FD_TEST( fd_histf_join( fd_histf_new( ctx->metrics.ingress_lead,    FD_MHIST_MIN( YUCACL, SLOT_LAST_INGRESS_LEAD_NANOS ),
                                                                      FD_MHIST_MAX( YUCACL, SLOT_LAST_INGRESS_LEAD_NANOS ) ) ) );
  FD_TEST( fd_histf_join( fd_histf_new( ctx->metrics.rx_wake,         FD_MHIST_MIN( YUCACL, RX_WAKE_DELAY_NANOS ),
                                                                      FD_MHIST_MAX( YUCACL, RX_WAKE_DELAY_NANOS ) ) ) );
  FD_TEST( fd_histf_join( fd_histf_new( ctx->metrics.batch_rx_kernel, FD_MHIST_MIN( YUCACL, BATCH_KERNEL_RX_DELAY_NANOS ),
                                                                      FD_MHIST_MAX( YUCACL, BATCH_KERNEL_RX_DELAY_NANOS ) ) ) );
  FD_TEST( fd_histf_join( fd_histf_new( ctx->metrics.pong_delay,      FD_METRICS_HISTOGRAM_YUCACL_PONG_DELAY_NANOS_MIN,
                                                                      FD_METRICS_HISTOGRAM_YUCACL_PONG_DELAY_NANOS_MAX ) ) );
  FD_TEST( fd_histf_join( fd_histf_new( ctx->metrics.result_queue_peak, FD_METRICS_HISTOGRAM_YUCACL_RESULT_QUEUE_PEAK_PER_SLOT_MIN,
                                                                        FD_METRICS_HISTOGRAM_YUCACL_RESULT_QUEUE_PEAK_PER_SLOT_MAX ) ) );
  FD_TEST( fd_histf_join( fd_histf_new( ctx->metrics.result_queue_delay, FD_METRICS_HISTOGRAM_YUCACL_RESULT_QUEUE_DELAY_NANOS_MIN,
                                                                         FD_METRICS_HISTOGRAM_YUCACL_RESULT_QUEUE_DELAY_NANOS_MAX ) ) );
  for( ulong i=0UL; i<FD_YUCACL_IN_MAX; i++ ) {
    ctx->result_held_seq[ i ] = ULONG_MAX;
    ctx->ord_held_seq   [ i ] = ULONG_MAX;
  }
  ulong const lag_min[ FD_YUCACL_SRC_CNT ] = { FD_METRICS_HISTOGRAM_YUCACL_PACK_RESULT_LAG_NANOS_MIN, FD_METRICS_HISTOGRAM_YUCACL_EXECLE_RESULT_LAG_NANOS_MIN,
                                               FD_METRICS_HISTOGRAM_YUCACL_MOTOR_RESULT_LAG_NANOS_MIN };
  ulong const lag_max[ FD_YUCACL_SRC_CNT ] = { FD_METRICS_HISTOGRAM_YUCACL_PACK_RESULT_LAG_NANOS_MAX, FD_METRICS_HISTOGRAM_YUCACL_EXECLE_RESULT_LAG_NANOS_MAX,
                                               FD_METRICS_HISTOGRAM_YUCACL_MOTOR_RESULT_LAG_NANOS_MAX };
  for( ulong i=0UL; i<FD_YUCACL_SRC_CNT; i++ ) FD_TEST( fd_histf_join( fd_histf_new( ctx->metrics.result_lag[ i ], lag_min[ i ], lag_max[ i ] ) ) );
  ctx->tick_per_ns = fd_tempo_tick_per_ns( NULL );
  for( ulong i=0UL; i<FD_YUCACL_INGRESS_CNT; i++ ) ctx->ingress[ i ].slot = ULONG_MAX;
}

int
fd_yucacl_no_session_log( fd_yucacl_tile_t * ctx,
                          long               now ) {
  if( FD_UNLIKELY( !ctx->enabled ) ) { /* set-yucacl --disable: no session is expected */
    ctx->no_session_ts = 0L;
    return 0;
  }
  for( ulong i=0UL; i<ctx->session_cnt; i++ ) {
    if( fd_yucacl_session_state( &ctx->session[ i ] )==FD_YUCACL_STATE_HEALTHY ) {
      ctx->no_session_ts = 0L;
      return 0;
    }
  }
  if( !ctx->no_session_ts ) {
    ctx->no_session_ts = now;
    return 0;
  }
  if( now-ctx->no_session_ts<FD_YUCACL_NO_SESSION_LOG_NS ) return 0;
  ctx->no_session_ts = now;
  FD_LOG_WARNING(( "yucacl: no builder session in the last %ld seconds", FD_YUCACL_NO_SESSION_LOG_NS/1000000000L ));
  return 1;
}

/* fd_yucacl_block_builder_poll notes the block engine's first block
   builder report.  It stays in use from then on, the block engine gone
   or not, as the bundle tile keeps it for pack's crank.  Returns 1 if
   this call noted it. */

static int
fd_yucacl_block_builder_poll( fd_yucacl_tile_t * ctx ) {
  if( FD_LIKELY( ctx->block_builder || !ctx->fee ) ) return 0;
  uchar pubkey[ 32 ];
  ulong commission;
  long  valid_until;
  if( FD_LIKELY( !fd_yucacl_fee_read( ctx->fee, pubkey, &commission, &valid_until ) ) ) return 0;
  ctx->block_builder = 1;
  FD_LOG_NOTICE(( "yucacl: the Block Engine reported a block builder" ));
  return 1;
}

void
fd_yucacl_client_housekeeping( fd_yucacl_tile_t * ctx ) {
  fd_yucacl_client_keyswitch( ctx );
  fd_yucacl_client_ctl( ctx );
  if( FD_UNLIKELY( fd_yucacl_block_builder_poll( ctx ) ) ) ctx->next_step_deadline = 0L; /* step now: a session may become active */
  long now = fd_yucacl_now( ctx );
  fd_yucacl_ingress_poll( ctx, now );
  fd_yucacl_no_session_log( ctx, now );
}

void
fd_yucacl_metrics_write( fd_yucacl_tile_t * ctx ) {
  fd_yucacl_metrics_t const * m = &ctx->metrics;
  long  now = fd_yucacl_now( ctx );
  ulong state[ FD_YUCACL_SESSION_MAX ] = {0}; /* a builder not configured is disconnected and down */
  ulong role [ FD_YUCACL_SESSION_MAX ] = {0};
  ulong age  [ FD_YUCACL_SESSION_MAX ] = {0};
  for( ulong i=0UL; i<ctx->session_cnt; i++ ) {
    fd_yucacl_session_t const * sess = &ctx->session[ i ];
    state[ i ] = fd_yucacl_session_state( sess );
    role [ i ] = state[ i ]!=FD_YUCACL_STATE_HEALTHY ? FD_METRICS_ENUM_YUCACL_ROLE_V_DOWN_IDX    :
                 ctx->active_idx==i                  ? FD_METRICS_ENUM_YUCACL_ROLE_V_ACTIVE_IDX  :
                 sess->standby                       ? FD_METRICS_ENUM_YUCACL_ROLE_V_STANDBY_IDX :
                                                       FD_METRICS_ENUM_YUCACL_ROLE_V_IDLE_IDX;
    age  [ i ] = sess->config_ts ? (ulong)fd_long_max( now-sess->config_ts, 0L ) : 0UL;
  }
  FD_MGAUGE_SET      ( YUCACL, ENABLED,           (ulong)ctx->enabled  );
  FD_MGAUGE_ENUM_COPY( YUCACL, STATE,             state                );
  FD_MGAUGE_ENUM_COPY( YUCACL, ROLE,              role                 );
  FD_MCNT_SET        ( YUCACL, ACTIVE_SWITCH,     m->active_switch     );
  FD_MCNT_SET        ( YUCACL, BOTH_ACTIVE,       m->both_active       );
  FD_MCNT_ENUM_COPY  ( YUCACL, CONNECT,           m->connect           );
  FD_MCNT_ENUM_COPY  ( YUCACL, DISCONNECT,        m->disconnect        );
  FD_MCNT_ENUM_COPY  ( YUCACL, DISCONNECT_REASON, m->disconnect_reason );
  FD_MCNT_ENUM_COPY  ( YUCACL, AUTH,              m->auth              );
  FD_MCNT_ENUM_COPY  ( YUCACL, HEARTBEAT_TX,      m->heartbeat_tx      );
  FD_MCNT_SET        ( YUCACL, HEARTBEAT_RX,      m->heartbeat_rx      );
  FD_MHIST_COPY      ( YUCACL, HEARTBEAT_ARRIVAL_DELTA_PRIMARY_NANOS,   m->heartbeat_delta[ 0 ] );
  FD_MHIST_COPY      ( YUCACL, HEARTBEAT_ARRIVAL_DELTA_SECONDARY_NANOS, m->heartbeat_delta[ 1 ] );
  FD_MCNT_ENUM_COPY  ( YUCACL, PONG_TX,           m->pong_tx           );
  FD_MHIST_COPY      ( YUCACL, PONG_DELAY_NANOS,  m->pong_delay        );
  FD_MCNT_ENUM_COPY  ( YUCACL, PING_ACKED,        m->ping_acked        );
  FD_MGAUGE_SET      ( YUCACL, HEALTHY,           ctx->active_idx!=ULONG_MAX );
  FD_MCNT_ENUM_COPY  ( YUCACL, HEALTHY_TRANSITION, m->healthy_transition );
  FD_MCNT_ENUM_COPY  ( YUCACL, STREAM_TRANSITION,  m->stream_transition  );
  FD_MCNT_ENUM_COPY  ( YUCACL, CONFIG_POLL,       m->config            );
  FD_MGAUGE_ENUM_COPY( YUCACL, CONFIG_AGE_NANOS,  age                  );
  FD_MCNT_SET        ( YUCACL, MSG_MALFORMED,     m->malformed         );
  FD_MCNT_ENUM_COPY  ( YUCACL, LEADER_STATE,      m->leader_state      );
  FD_MHIST_COPY      ( YUCACL, LEADER_STATE_DELAY_NANOS, m->leader_state_delay );
  int ls = ctx->leader_state.slot!=ULONG_MAX;
  FD_MGAUGE_SET      ( YUCACL, LEADER_STATE_SLOT,          ls ? ctx->leader_state.slot                                   : 0UL );
  FD_MGAUGE_SET      ( YUCACL, LEADER_STATE_SLOT_END_NANOS, ls ? (ulong)fd_long_max( ctx->leader_state.slot_end_ns, 0L ) : 0UL );
  FD_MGAUGE_SET      ( YUCACL, TPU_GRACE_NANOS,   ctx->tpu_grace_start ? (ulong)fd_long_max( now-ctx->tpu_grace_start, 0L ) : 0UL );
  FD_MGAUGE_SET      ( YUCACL, TPU_ADVERT,        fd_yucacl_tpu_advert( ctx ) );
  FD_MCNT_SET        ( YUCACL, TPU_GRACE_EXPIRED, m->tpu_grace_expired );
  FD_MGAUGE_SET      ( YUCACL, SHRED_RECEIVERS,   ctx->shred_cnt       );
  FD_MCNT_ENUM_COPY  ( YUCACL, BUNDLE_STREAM_OPENED, m->bundle_stream_opened );
  FD_MCNT_ENUM_COPY  ( YUCACL, BUNDLE_STREAM_ENDED,  m->bundle_stream_ended  );
  FD_MCNT_ENUM_COPY  ( YUCACL, BUNDLE_SENT,          m->bundle_sent          );
  FD_MCNT_ENUM_COPY  ( YUCACL, BUNDLE_STREAM_FULL,   m->bundle_stream_full   );
  FD_MCNT_ENUM_COPY  ( YUCACL, BUNDLE_DROPPED,       m->bundle_dropped       );
  FD_MCNT_ENUM_COPY  ( YUCACL, LOCAL_TXN,            m->local_txn            );
  FD_MCNT_ENUM_COPY  ( YUCACL, TXN_SEND_BLOCKED,     m->txn_send_blocked     );
  FD_MCNT_ENUM_COPY  ( YUCACL, SLOT_REPORT,          m->slot_report          );
  ulong bundle_active[ FD_YUCACL_BUNDLE_STREAM_MAX ] = {0};
  for( ulong i=0UL; i<FD_YUCACL_BUNDLE_STREAM_MAX && ctx->active_idx!=ULONG_MAX; i++ ) bundle_active[ i ] = !!ctx->session[ ctx->active_idx ].bundle_stream[ i ];
  FD_MGAUGE_ENUM_COPY( YUCACL, BUNDLE_STREAM_ACTIVE, bundle_active           );
  FD_MCNT_SET        ( YUCACL, BATCH_MESSAGE_RX,     m->batch_msg_rx         );
  FD_MCNT_ENUM_COPY  ( YUCACL, BATCH_RX,             m->batch_rx             );
  FD_MCNT_SET        ( YUCACL, TXN_PUBLISHED,        m->txn_published        );
  FD_MCNT_SET        ( YUCACL, ATOMIC_BATCH_PUBLISHED, m->atomic_batch_published );
  FD_MGAUGE_SET      ( YUCACL, TXN_PENDING,          ctx->pending_cnt        );
  FD_MCNT_ENUM_COPY  ( YUCACL, SLOT_INGRESS,         m->slot_ingress         );
  FD_MCNT_ENUM_COPY  ( YUCACL, SLOT_INGRESS_TXN,     m->slot_ingress_txn     );
  FD_MCNT_ENUM_COPY  ( YUCACL, HEALTHY_LEADER_SLOT,  m->healthy_slot         );
  FD_MHIST_COPY      ( YUCACL, SLOT_LAST_INGRESS_LEAD_NANOS, m->ingress_lead  );
  ulong current[ FD_METRICS_ENUM_YUCACL_CURRENT_INGRESS_CNT ] = {0};
  current[ fd_yucacl_ingress_current( ctx ) ] = 1UL;
  FD_MGAUGE_ENUM_COPY( YUCACL, CURRENT_SLOT_INGRESS, current                 );
  FD_MCNT_ENUM_COPY  ( YUCACL, RESULT_SENT,          m->result_sent          );
  FD_MCNT_ENUM_COPY  ( YUCACL, RESULT_DROPPED,       m->result_dropped       );
  FD_MCNT_SET        ( YUCACL, RESULT_BACKPRESSURED, m->result_backpressured );
  FD_MCNT_SET        ( YUCACL, RESULT_REORDERED,     m->result_reordered     );
  FD_MCNT_SET        ( YUCACL, RESULT_SKIPPED,       m->result_skipped       );
  FD_MCNT_ENUM_COPY  ( YUCACL, RESULT_GAP_DETECTED,  m->result_gap           );
  FD_MHIST_COPY      ( YUCACL, PACK_RESULT_LAG_NANOS,   m->result_lag[ FD_YUCACL_SRC_PACK   ] );
  FD_MHIST_COPY      ( YUCACL, EXECLE_RESULT_LAG_NANOS, m->result_lag[ FD_YUCACL_SRC_EXECLE ] );
  FD_MHIST_COPY      ( YUCACL, MOTOR_RESULT_LAG_NANOS,  m->result_lag[ FD_YUCACL_SRC_MOTOR  ] );
  FD_MHIST_COPY      ( YUCACL, RESULT_QUEUE_PEAK_PER_SLOT, m->result_queue_peak );
  FD_MCNT_ENUM_COPY  ( YUCACL, RESULT_MESSAGE,       m->result_msg           );
  FD_MHIST_COPY      ( YUCACL, RESULT_QUEUE_DELAY_NANOS, m->result_queue_delay );
  FD_MCNT_ENUM_COPY  ( YUCACL, STEPPED,              m->step                 );
  FD_MCNT_SET        ( YUCACL, TAKEOVER,             m->takeover             );
  FD_MCNT_SET        ( YUCACL, RELEASE,              m->release              );
  FD_MHIST_COPY      ( YUCACL, RX_WAKE_DELAY_NANOS,  m->rx_wake              );
  FD_MHIST_COPY      ( YUCACL, BATCH_KERNEL_RX_DELAY_NANOS, m->batch_rx_kernel );
  ulong rtt_sample[ FD_YUCACL_SESSION_MAX ] = {0};
  ulong rtt_smooth[ FD_YUCACL_SESSION_MAX ] = {0};
  ulong rtt_dev   [ FD_YUCACL_SESSION_MAX ] = {0};
  ulong rtt_valid [ FD_YUCACL_SESSION_MAX ] = {0};
  fd_grpc_client_metrics_t grpc = {0};
  ulong grpc_streams = 0UL;
  for( ulong i=0UL; i<ctx->session_cnt; i++ ) {
    fd_yucacl_session_t const * sess = &ctx->session[ i ];
    rtt_sample[ i ] = (ulong)sess->rtt->latest_rtt;
    rtt_smooth[ i ] = (ulong)sess->rtt->smoothed_rtt;
    rtt_dev   [ i ] = (ulong)sess->rtt->var_rtt;
    rtt_valid [ i ] = (ulong)sess->rtt->is_rtt_valid;
    grpc.stream_chunks_tx_bytes += sess->grpc_metrics->stream_chunks_tx_bytes;
    grpc.stream_chunks_rx_cnt   += sess->grpc_metrics->stream_chunks_rx_cnt;
    grpc.stream_chunks_rx_bytes += sess->grpc_metrics->stream_chunks_rx_bytes;
    grpc.requests_sent          += sess->grpc_metrics->requests_sent;
    grpc_streams                += sess->grpc_client->stream_cnt;
  }
  FD_MGAUGE_ENUM_COPY( YUCACL, RTT_SAMPLE_NANOS,    rtt_sample );
  FD_MGAUGE_ENUM_COPY( YUCACL, RTT_SMOOTHED_NANOS,  rtt_smooth );
  FD_MGAUGE_ENUM_COPY( YUCACL, RTT_DEVIATION_NANOS, rtt_dev    );
  FD_MGAUGE_ENUM_COPY( YUCACL, RTT_VALID,           rtt_valid  );

  /* The kernel's view of each connection, 0 while disconnected */
  ulong tcp_min_rtt[ FD_YUCACL_SESSION_MAX ] = {0};
  ulong tcp_rtt    [ FD_YUCACL_SESSION_MAX ] = {0};
  ulong tcp_retrans[ FD_YUCACL_SESSION_MAX ] = {0};
  ulong tcp_cwnd   [ FD_YUCACL_SESSION_MAX ] = {0};
  for( ulong i=0UL; i<ctx->session_cnt; i++ ) {
    fd_yucacl_session_t const * sess = &ctx->session[ i ];
    struct tcp_info ti;
    socklen_t       ti_sz = sizeof(ti);
    if( sess->tcp_sock<0 || !sess->tcp_sock_connected || 0!=getsockopt( sess->tcp_sock, IPPROTO_TCP, TCP_INFO, &ti, &ti_sz ) ) continue;
    tcp_min_rtt[ i ] = (ulong)ti.tcpi_min_rtt*1000UL;
    tcp_rtt    [ i ] = (ulong)ti.tcpi_rtt*1000UL;
    tcp_retrans[ i ] = (ulong)ti.tcpi_total_retrans;
    tcp_cwnd   [ i ] = (ulong)ti.tcpi_snd_cwnd;
  }
  FD_MGAUGE_ENUM_COPY( YUCACL, TCP_MIN_RTT_NANOS,    tcp_min_rtt );
  FD_MGAUGE_ENUM_COPY( YUCACL, TCP_RTT_NANOS,        tcp_rtt     );
  FD_MGAUGE_ENUM_COPY( YUCACL, TCP_RETRANSMIT_COUNT, tcp_retrans );
  FD_MGAUGE_ENUM_COPY( YUCACL, TCP_CWND_COUNT,       tcp_cwnd    );
  FD_MCNT_SET        ( YUCACL, GRPC_BYTES_TX,       grpc.stream_chunks_tx_bytes );
  FD_MCNT_SET        ( YUCACL, GRPC_BYTES_RX,       grpc.stream_chunks_rx_bytes );
  FD_MCNT_SET        ( YUCACL, GRPC_CHUNK_RX,       grpc.stream_chunks_rx_cnt   );
  FD_MCNT_SET        ( YUCACL, GRPC_REQUEST_SENT,   grpc.requests_sent          );
  FD_MGAUGE_SET      ( YUCACL, GRPC_STREAM_ACTIVE,  grpc_streams                );
  ulong queued[ FD_YUCACL_SESSION_MAX ] = {0};
  for( ulong i=0UL; i<ctx->session_cnt; i++ ) queued[ i ] = ctx->session[ i ].result_cnt;
  FD_MGAUGE_ENUM_COPY( YUCACL, RESULT_QUEUED,        queued                  );
  FD_MGAUGE_SET      ( YUCACL, BUNDLE_TILE,          (ulong)!!ctx->fee       );
  FD_MGAUGE_SET      ( YUCACL, BLOCK_BUILDER_REPORTED, (ulong)ctx->block_builder );
  FD_MGAUGE_SET      ( YUCACL, BLOCK_OWNED,          ctx->status && ( fd_yucacl_status_query( ctx->status ) & FD_YUCACL_STATUS_OVERRIDE_ACTIVE ) );
}

/* fd_yucacl_client_ctl follows set-yucacl: a
   request the admin tile hands over (fd_yucacl_ctl.h), applied whole or
   not at all, answered with the status after it (get-yucacl reads the
   status alone).

   - A builder's address (resolved by the command): refused if boot
     refuses it (fd_yucacl_builder_addr_ok), or if it is the other
     builder's (a builder ends the older of a validator's two
     sessions).  Its session closes and connects to the new address at
     once; the secondary of a client booted with one builder is added.
     A new builder starts a new scheduler_gen (the results owed to the
     old one are dropped) and has no config yet.
   - --disable: disabled first, so closing one session never makes the
     other active; both sessions close and the step connects none.  No
     session is active, so the block goes back to pack
     (fd_yucacl_refresh_active) and gossip goes back to this
     validator's own TPU at once (fd_yucacl_fanout).  Both sessions
     start a new scheduler_gen, and the Jito bundles
     waiting for a stream are dropped.
   - --enable: both sessions connect at the next step, without the
     backoff. */

static void
fd_yucacl_ctl_status( fd_yucacl_tile_t const * ctx,
                      fd_yucacl_ctl_reply_t *  reply ) {
  reply->enabled     = (ulong)ctx->enabled;
  reply->builder_cnt = ctx->session_cnt;
  for( ulong i=0UL; i<FD_YUCACL_SESSION_MAX; i++ ) {
    fd_yucacl_session_t const * sess = &ctx->session[ i ];
    fd_yucacl_ctl_builder_t *   b    = &reply->builder[ i ];
    *b = (fd_yucacl_ctl_builder_t){0};
    if( i>=ctx->session_cnt ) continue;
    fd_cstr_ncpy( b->url, sess->url, sizeof(b->url) );
    b->ip4     = sess->builder_ip4;
    b->port    = sess->builder_port;
    b->state   = (uchar)fd_yucacl_session_state( sess );
    b->standby = (uchar)sess->standby;
  }
  reply->active     = ctx->active_idx;
  reply->tpu_advert = fd_yucacl_tpu_advert( ctx );
  reply->tpu        = ctx->adv_tpu;
  reply->tpu_fwd    = ctx->adv_tpu_fwd;
}

static int
fd_yucacl_ctl_builder( fd_yucacl_tile_t *          ctx,
                       fd_yucacl_ctl_req_t const * req,
                       long                        now,
                       fd_yucacl_ctl_reply_t *     reply ) {
  ulong idx = req->builder;
  if( FD_UNLIKELY( idx>=FD_YUCACL_SESSION_MAX ) ) {
    fd_cstr_printf( reply->error, sizeof(reply->error), NULL, "builder %lu out of range [0,%lu]", idx, FD_YUCACL_SESSION_MAX-1UL );
    return 0;
  }
  if( FD_UNLIKELY( !fd_yucacl_builder_addr_ok( req->ip4, req->port ) ) ) {
    fd_cstr_printf( reply->error, sizeof(reply->error), NULL, FD_IP4_ADDR_FMT ":%hu is no builder address (0.0.0.0, multicast or broadcast)",
                    FD_IP4_ADDR_FMT_ARGS( req->ip4 ), fd_ushort_bswap( req->port ) );
    return 0;
  }
  for( ulong i=0UL; i<ctx->session_cnt; i++ ) {
    fd_yucacl_session_t const * other = &ctx->session[ i ];
    if( FD_UNLIKELY( i!=idx && other->builder_ip4==req->ip4 && other->builder_port==req->port ) ) {
      fd_cstr_printf( reply->error, sizeof(reply->error), NULL, FD_IP4_ADDR_FMT ":%hu is the %s builder already",
                      FD_IP4_ADDR_FMT_ARGS( req->ip4 ), fd_ushort_bswap( req->port ), session_str[ i ] );
      return 0;
    }
  }

  fd_yucacl_session_t * sess  = &ctx->session[ idx ];
  int                   added = idx>=ctx->session_cnt;
  int                   moved = added || sess->builder_ip4!=req->ip4 || sess->builder_port!=req->port;
  if( FD_UNLIKELY( added ) ) ctx->session_cnt = idx+1UL;
  if( sess->tcp_sock>=0 ) fd_yucacl_close( sess, FD_METRICS_ENUM_YUCACL_DISCONNECT_V_CONTROL_IDX, now );

  sess->builder_ip4   = req->ip4;
  sess->builder_port  = req->port;
  sess->backoff_lg    = 0U;
  sess->backoff_until = now;
  fd_cstr_ncpy( sess->url, req->url, sizeof(sess->url) );
  fd_grpc_client_set_authority( sess->grpc_client, req->host, strnlen( req->host, sizeof(req->host) ), fd_ushort_bswap( req->port ) );
  if( moved ) {
    fd_yucacl_session_new_gen( sess );
    sess->config    = (yuca_types_YucaConfig)yuca_types_YucaConfig_init_zero;
    sess->config_ts = 0L;
    if( ctx->adv_cfg==&sess->config ) ctx->adv_cfg = NULL; /* the advert came from the old builder */
  }
  FD_LOG_NOTICE(( "yucacl: set-yucacl: the " FD_YUCACL_BUILDER_FMT " is `%s`%s", FD_YUCACL_BUILDER_ARGS( sess ), sess->url,
                  added ? ", added" : moved ? "" : ", unchanged, reconnecting" ));
  return 1;
}

static void
fd_yucacl_ctl_enable( fd_yucacl_tile_t * ctx,
                      int                enable,
                      long               now ) {
  if( enable==ctx->enabled ) return;
  ctx->enabled = enable;
  if( enable ) {
    for( ulong i=0UL; i<ctx->session_cnt; i++ ) {
      ctx->session[ i ].backoff_lg    = 0U;
      ctx->session[ i ].backoff_until = now;
    }
    FD_LOG_NOTICE(( "yucacl: set-yucacl: enabled, connecting" ));
    return;
  }
  for( ulong i=0UL; i<ctx->session_cnt; i++ ) {
    fd_yucacl_session_t * sess = &ctx->session[ i ];
    if( sess->tcp_sock>=0 ) fd_yucacl_close( sess, FD_METRICS_ENUM_YUCACL_DISCONNECT_V_CONTROL_IDX, now );
    fd_yucacl_session_new_gen( sess );
  }
  fd_yucacl_refresh_active( ctx );
  /* The Jito bundles waiting would be stale by the next --enable */
  ctx->metrics.bundle_dropped[ FD_METRICS_ENUM_YUCACL_BUNDLE_DROP_V_NO_SESSION_IDX ] += ctx->bundle_cnt;
  ctx->bundle_cnt       = 0UL;
  ctx->bundle_pb_sz     = 0UL;
  ctx->bundle_full_mask = 0UL;
  FD_LOG_NOTICE(( "yucacl: set-yucacl: disabled, no session; the block and the TPU are this validator's own" ));
}

void
fd_yucacl_client_ctl( fd_yucacl_tile_t * ctx ) {
  if( FD_UNLIKELY( !ctx->ctl ) ) return;
  fd_yucacl_ctl_req_t const * req = fd_yucacl_ctl_pending( ctx->ctl );
  if( FD_LIKELY( !req ) ) return;
  fd_yucacl_ctl_reply_t * reply = &ctx->ctl->reply;
  long                    now   = fd_yucacl_now( ctx );
  reply->ok       = 0UL;
  reply->error[0] = '\0';
  if( FD_UNLIKELY( req->cmd & FD_YUCACL_CTL_CMD_BUILDER ) && !fd_yucacl_ctl_builder( ctx, req, now, reply ) ) {
    FD_LOG_WARNING(( "yucacl: set-yucacl refused: %s", reply->error ));
  } else {
    if( req->cmd & FD_YUCACL_CTL_CMD_ENABLE ) fd_yucacl_ctl_enable( ctx, !!req->enable, now );
    reply->ok = 1UL;
  }
  if( req->cmd ) ctx->next_step_deadline = 0L; /* step now: connect, publish the fanout */
  fd_yucacl_ctl_status( ctx, reply );
  fd_yucacl_ctl_done( ctx->ctl );
}

/* fd_yucacl_session_state: a session is healthy only when every layer is (the connection, the
   proof accepted with a BuilderHeartBeat, a config on this
   connection).  No heartbeat for FD_YUCACL_SILENCE_NS closes the
   connection, so a healthy session's heartbeats are recent. */

ulong
fd_yucacl_session_state( fd_yucacl_session_t const * sess ) {
  if( sess->tcp_sock<0 ) return FD_YUCACL_STATE_DISCONNECTED;
  if( sess->live       ) return sess->config_ok ? FD_YUCACL_STATE_HEALTHY : FD_YUCACL_STATE_LIVE;
  if( !sess->tcp_sock_connected || !fd_grpc_client_is_connected( sess->grpc_client ) ) return FD_YUCACL_STATE_CONNECTING;
  return FD_YUCACL_STATE_AUTHENTICATING;
}

yuca_types_YucaConfig const *
fd_yucacl_client_config( fd_yucacl_tile_t const * ctx ) {
  return ctx->active_idx!=ULONG_MAX ? &ctx->session[ ctx->active_idx ].config : NULL;
}

/* fd_yucacl_refresh_active: the active session is the first healthy session whose last heartbeat
   does not say standby, or none (always none while halted or
   disabled, and, with the bundle tile, until the block engine reported
   a block builder: pack runs no batch of a slot before its tip crank,
   which names that builder, so a builder taking the block before would
   leave it empty; without the bundle tile pack has no crank and the
   builder's batches go at once).  A
   builder's first heartbeat confirms its session whatever its role;
   the role is read from the last one.  Both saying they build is
   counted, and the primary builds.  Called wherever a session's health
   or role changes: a close, each heartbeat and config (so a role change
   takes effect before the next message of that builder is read), and
   at the end of every step. */

static void
fd_yucacl_refresh_active( fd_yucacl_tile_t * ctx ) {
  ulong next     = ULONG_MAX;
  ulong building = 0UL;
  for( ulong i=0UL; i<ctx->session_cnt && !ctx->halted && ctx->enabled; i++ ) {
    fd_yucacl_session_t const * sess = &ctx->session[ i ];
    if( FD_UNLIKELY( sess->standby ) ) continue;
    if( FD_UNLIKELY( fd_yucacl_session_state( sess )!=FD_YUCACL_STATE_HEALTHY ) ) continue;
    building++;
    if( next==ULONG_MAX ) next = i;
  }
  fd_yucacl_block_builder_poll( ctx );
  if( FD_UNLIKELY( ctx->fee && !ctx->block_builder ) ) {
    if( FD_UNLIKELY( next!=ULONG_MAX && !ctx->block_builder_warned ) ) {
      ctx->block_builder_warned = 1;
      FD_LOG_WARNING(( "yucacl: no block builder from the Block Engine: the tip crank cannot run, so no builder takes the block" ));
    }
    next     = ULONG_MAX;
    building = 0UL;
  }
  int both_active = building>1UL;
  if( FD_UNLIKELY( both_active && !ctx->both_active ) ) {
    ctx->metrics.both_active++;
    FD_LOG_WARNING(( "yucacl: both builders say they build; building with the primary" ));
  }
  ctx->both_active = both_active;

  ulong prev = ctx->active_idx;
  if( FD_LIKELY( next==prev ) ) return;
  ctx->active_idx = next;
  if( prev==ULONG_MAX ) ctx->metrics.healthy_transition[ FD_METRICS_ENUM_YUCACL_TRANSITION_V_UP_IDX   ]++;
  if( next==ULONG_MAX ) ctx->metrics.healthy_transition[ FD_METRICS_ENUM_YUCACL_TRANSITION_V_DOWN_IDX ]++;
  if( prev!=ULONG_MAX ) {
    FD_LOG_NOTICE(( "yucacl: the " FD_YUCACL_BUILDER_FMT " no longer builds: what it sent that pack has not scheduled is dropped unanswered",
                    FD_YUCACL_BUILDER_ARGS( &ctx->session[ prev ] ) ));
  }
  if( next!=ULONG_MAX ) {
    if( FD_UNLIKELY( ctx->last_active_idx!=ULONG_MAX && ctx->last_active_idx!=next ) ) ctx->metrics.active_switch++;
    ctx->last_active_idx = next;
    FD_LOG_NOTICE(( "yucacl: building with the " FD_YUCACL_BUILDER_FMT ", from the next leader slot", FD_YUCACL_BUILDER_ARGS( &ctx->session[ next ] ) ));
  } else {
    FD_LOG_WARNING(( "yucacl: no active builder" ));
  }

  /* The active session changed, from prev to next (ULONG_MAX: none),
     mid-slot included.  This is where the leader follows it:

     - The pack hand-back: if prev was a session, the block goes back
       to pack at once and pack retires the pending work of the
       previous builder (fd_yucacl_block_release).  That work is
       dropped, never moved to the new builder; the new one takes the
       block once pack acknowledged (fd_yucacl_block_own, from the
       tile's after_credit).
     - The slot under way is no builder's any more
       (fd_yucacl_leader_disown): the rest of it gets no LeaderState, as
       next never saw what was committed in it.  next builds from the
       next leader slot, which pack opens in client mode (pack also
       keeps a slot it opened with the block its own to its end).
     - The TPU advert and the shred receivers follow the active session
       (fd_yucacl_fanout), published after the step that changed it.
     - The Jito bundles go to the active session's ForwardBundles
       streams (fd_yucacl_bundle_step), open on both sessions; what
       waits goes to the next active one, and what comes while none is
       active is dropped.
     - The leader's own transactions waiting for prev are dropped and
       the leader window ends (fd_yucacl_txn_flush): next gets those
       pack keeps out of the block from the first leader slot it owns
       on. */

  fd_yucacl_leader_disown( ctx );
  fd_yucacl_txn_flush( ctx );
  if( prev!=ULONG_MAX ) fd_yucacl_block_release( ctx );
}

/* Responses ***********************************************************/

/* fd_yucacl_on_challenge signs the challenge of a GetAuthChallenge
   answer, for the step to send the proof.  The sign tile only signs an
   exact FD_KEYGUARD_PAYLOAD_YUCA_AUTH and aborts on anything else, so
   anything else is refused here. */

static void
fd_yucacl_on_challenge( fd_yucacl_session_t * sess,
                        uchar const *         protobuf,
                        ulong                 protobuf_sz ) {
  fd_yucacl_tile_t * ctx = sess->tile;
  if( FD_UNLIKELY( !sess->challenge_wait ) ) {
    /* One answer per call: another would be signed again and open a
       second scheduler stream */
    ctx->metrics.malformed++;
    return;
  }
  sess->challenge_wait = 0;
  yuca_api_AuthChallengeResponse resp = yuca_api_AuthChallengeResponse_init_zero;
  pb_istream_t is = pb_istream_from_buffer( protobuf, protobuf_sz );
  uchar payload[ FD_KEYGUARD_YUCA_AUTH_SZ ];
  if( FD_UNLIKELY( !pb_decode( &is, &yuca_api_AuthChallengeResponse_msg, &resp ) ||
                   strnlen( resp.challenge_to_sign, sizeof(resp.challenge_to_sign) )!=FD_KEYGUARD_YUCA_AUTH_CHALLENGE_SZ ) ) {
    FD_LOG_WARNING(( "yucacl: the " FD_YUCACL_BUILDER_FMT "'s AuthChallengeResponse holds no %lu byte challenge",
                     FD_YUCACL_BUILDER_ARGS( sess ), FD_KEYGUARD_YUCA_AUTH_CHALLENGE_SZ ));
    fd_yucacl_auth_fail( sess );
    return;
  }
  fd_memcpy( payload,                                FD_KEYGUARD_YUCA_AUTH_LABEL, FD_KEYGUARD_YUCA_AUTH_LABEL_SZ     );
  fd_memcpy( payload+FD_KEYGUARD_YUCA_AUTH_LABEL_SZ, resp.challenge_to_sign,      FD_KEYGUARD_YUCA_AUTH_CHALLENGE_SZ );
  if( FD_UNLIKELY( fd_keyguard_payload_match( payload, sizeof(payload), FD_KEYGUARD_SIGN_TYPE_ED25519 )!=FD_KEYGUARD_PAYLOAD_YUCA_AUTH ) ) {
    FD_LOG_WARNING(( "yucacl: the " FD_YUCACL_BUILDER_FMT "'s challenge is not a payload the sign tile signs", FD_YUCACL_BUILDER_ARGS( sess ) ));
    fd_yucacl_auth_fail( sess );
    return;
  }

  uchar sig[ 64 ];
  fd_keyguard_client_sign( ctx->keyguard_client, sig, payload, sizeof(payload), FD_KEYGUARD_SIGN_TYPE_ED25519 );

  sess->proof = (yuca_types_AuthProof)yuca_types_AuthProof_init_zero;
  fd_memcpy( sess->proof.challenge_to_sign, resp.challenge_to_sign, FD_KEYGUARD_YUCA_AUTH_CHALLENGE_SZ+1UL );
  fd_memcpy( sess->proof.validator_pubkey,  ctx->identity_b58,      sizeof(ctx->identity_b58)                );
  fd_base58_encode_64( sig, NULL, sess->proof.signature );
  /* pack keeps a batch for a later slot of ours, up to
     FD_YUCACL_HOLD_SLOTS_AHEAD ahead, until that slot and runs it only
     there */
  sess->proof.holds_later_slot_batches = FD_YUCACL_HOLD_SLOTS_AHEAD>0UL;
  sess->proof.capabilities             = FD_YUCACL_CAP_FORWARD_TXNS | FD_YUCACL_CAP_SLOT_REPORT;
  sess->proof_ready = 1;
}

static void
fd_yucacl_on_config( fd_yucacl_session_t * sess,
                     uchar const *         protobuf,
                     ulong                 protobuf_sz,
                     long                  now ) {
  fd_yucacl_tile_t * ctx = sess->tile;
  sess->config_wait = 0;
  yuca_api_ConfigResponse resp = yuca_api_ConfigResponse_init_zero;
  pb_istream_t is = pb_istream_from_buffer( protobuf, protobuf_sz );
  if( FD_UNLIKELY( !pb_decode( &is, &yuca_api_ConfigResponse_msg, &resp ) || !resp.has_yuca_config ) ) {
    FD_LOG_WARNING(( "yucacl: the " FD_YUCACL_BUILDER_FMT "'s ConfigResponse does not decode, or holds no config", FD_YUCACL_BUILDER_ARGS( sess ) ));
    ctx->metrics.config[ FD_METRICS_ENUM_YUCACL_OUTCOME_V_FAIL_IDX ]++;
    return;
  }
  sess->config    = resp.yuca_config;
  sess->config_ts = now;
  sess->config_ok = 1;
  ctx->metrics.config[ FD_METRICS_ENUM_YUCACL_OUTCOME_V_OK_IDX ]++;
  fd_yucacl_refresh_active( ctx );
}

/* fd_yucacl_on_scheduler takes a SchedulerResponse.  The first
   BuilderHeartBeat is the proof accepted; every one keeps the session
   alive and says whether the builder is a standby.  A Ping is answered
   by the step.  A MultipleAtomicTxnBatch goes to fd_yucacl_batch_rx. */

static void
fd_yucacl_on_scheduler( fd_yucacl_session_t * sess,
                        uchar const *         protobuf,
                        ulong                 protobuf_sz,
                        long                  now ) {
  fd_yucacl_tile_t * ctx = sess->tile;
  yuca_api_SchedulerResponse resp = yuca_api_SchedulerResponse_init_zero;
  pb_istream_t is = pb_istream_from_buffer( protobuf, protobuf_sz );
  if( FD_UNLIKELY( !pb_decode( &is, &yuca_api_SchedulerResponse_msg, &resp ) ||
                   resp.which_versioned_msg!=yuca_api_SchedulerResponse_v0_tag ) ) {
    ctx->metrics.malformed++;
    return;
  }
  switch( resp.versioned_msg.v0.which_resp ) {
  case yuca_api_SchedulerResponseV0_heart_beat_tag: {
    int   standby = !!resp.versioned_msg.v0.resp.heart_beat.standby;
    ulong sent_us = resp.versioned_msg.v0.resp.heart_beat.time_sent_microseconds;
    sess->last_rx = now;
    ctx->metrics.heartbeat_rx++;
    if( FD_LIKELY( sent_us ) ) {
      fd_histf_sample( ctx->metrics.heartbeat_delta[ sess->idx ], fd_ulong_sat_sub( (ulong)fd_long_max( now, 0L ), fd_ulong_sat_mul( sent_us, 1000UL ) ) );
    }
    if( FD_UNLIKELY( !sess->live ) ) {
      ctx->metrics.stream_transition[ FD_METRICS_ENUM_YUCACL_TRANSITION_V_UP_IDX ]++;
      sess->live           = 1;
      sess->backoff_lg     = 0U;
      sess->next_heartbeat = now;
      sess->next_config    = now;
      ctx->metrics.auth[ FD_METRICS_ENUM_YUCACL_OUTCOME_V_OK_IDX ]++;
      FD_LOG_NOTICE(( "yucacl: session with the " FD_YUCACL_BUILDER_FMT " live, %s", FD_YUCACL_BUILDER_ARGS( sess ), standby ? "standby" : "active" ));
    } else if( FD_UNLIKELY( sess->standby!=standby ) ) {
      FD_LOG_NOTICE(( "yucacl: the " FD_YUCACL_BUILDER_FMT " says it is %s", FD_YUCACL_BUILDER_ARGS( sess ), standby ? "standby" : "active" ));
    }
    sess->standby = standby;
    sess->caps    = resp.versioned_msg.v0.resp.heart_beat.capabilities;
    fd_yucacl_refresh_active( ctx );
    break;
  }
  case yuca_api_SchedulerResponseV0_ping_tag:
    sess->pong_pending = 1;
    sess->pong_id      = resp.versioned_msg.v0.resp.ping.id;
    sess->pong_rx_ns   = now;
    break;
  case yuca_api_SchedulerResponseV0_multiple_atomic_txn_batch_tag: {
    long rx_ts = fd_grpc_client_rx_ts( sess->grpc_client );
    if( FD_LIKELY( rx_ts ) ) fd_histf_sample( ctx->metrics.batch_rx_kernel, (ulong)fd_long_max( now-rx_ts, 0L ) );
    fd_yucacl_batch_rx( sess, protobuf, protobuf_sz, now );
    break;
  }
  default:
    break;
  }
}

/* gRPC callbacks (app_ctx is the session) ******************************/

static void
fd_yucacl_grpc_conn_established( void * app_ctx ) {
  fd_yucacl_session_t * sess = app_ctx;
  FD_LOG_INFO(( "yucacl: HTTP/2 connection to the " FD_YUCACL_BUILDER_FMT " established", FD_YUCACL_BUILDER_ARGS( sess ) ));
}

static void
fd_yucacl_grpc_conn_dead( void * app_ctx,
                          uint   h2_err,
                          int    closed_by ) {
  fd_yucacl_session_t * sess = app_ctx;
  FD_LOG_INFO(( "yucacl: HTTP/2 connection to the " FD_YUCACL_BUILDER_FMT " closed %s (%u-%s)",
                FD_YUCACL_BUILDER_ARGS( sess ), closed_by ? "by the builder" : "on an error", h2_err, fd_h2_strerror( h2_err ) ));
  fd_yucacl_fail( sess, FD_METRICS_ENUM_YUCACL_DISCONNECT_V_IO_IDX );
}

static void
fd_yucacl_grpc_tx_complete( void * app_ctx,
                            ulong  request_ctx ) {
  (void)app_ctx; (void)request_ctx;
}

static void
fd_yucacl_grpc_rx_start( void * app_ctx,
                         ulong  request_ctx ) {
  (void)app_ctx; (void)request_ctx;
}

static void
fd_yucacl_grpc_rx_msg( void *       app_ctx,
                       void const * protobuf,
                       ulong        protobuf_sz,
                       ulong        request_ctx ) {
  fd_yucacl_session_t * sess = app_ctx;
  if( request_ctx>=FD_YUCACL_REQ_BUNDLE ) { fd_yucacl_bundle_rx_msg( sess, request_ctx, protobuf, protobuf_sz ); return; }
  switch( request_ctx ) {
  case FD_YUCACL_REQ_CHALLENGE: fd_yucacl_on_challenge( sess, protobuf, protobuf_sz );                               break;
  case FD_YUCACL_REQ_CONFIG:    fd_yucacl_on_config   ( sess, protobuf, protobuf_sz, fd_yucacl_now( sess->tile ) ); break;
  case FD_YUCACL_REQ_STREAM:    fd_yucacl_on_scheduler( sess, protobuf, protobuf_sz, fd_yucacl_now( sess->tile ) ); break;
  default:                      FD_LOG_CRIT(( "unexpected request_ctx %lu", request_ctx ));
  }
}

/* fd_yucacl_grpc_rx_end ends a call.  A unary call that brought no
   answer failed; the scheduler stream ending ends the session (a
   refused proof, if it never went live). */

static void
fd_yucacl_grpc_rx_end( void *                app_ctx,
                       ulong                 request_ctx,
                       fd_grpc_resp_hdrs_t * resp ) {
  fd_yucacl_session_t * sess = app_ctx;
  resp->grpc_msg_len = (uint)fd_url_unescape( resp->grpc_msg, resp->grpc_msg_len );
  if( request_ctx>=FD_YUCACL_REQ_BUNDLE ) { fd_yucacl_bundle_rx_end( sess, request_ctx, resp ); return; }
  switch( request_ctx ) {
  case FD_YUCACL_REQ_CHALLENGE:
    if( FD_UNLIKELY( sess->challenge_wait ) ) {
      FD_LOG_WARNING(( "yucacl: GetAuthChallenge to the " FD_YUCACL_BUILDER_FMT " failed (HTTP status %u, gRPC status %u-%s): %.*s",
                       FD_YUCACL_BUILDER_ARGS( sess ), resp->h2_status, resp->grpc_status, fd_grpc_status_cstr( resp->grpc_status ),
                       (int)resp->grpc_msg_len, resp->grpc_msg ));
      sess->challenge_wait = 0;
      fd_yucacl_auth_fail( sess );
    }
    break;
  case FD_YUCACL_REQ_CONFIG:
    if( FD_UNLIKELY( sess->config_wait ) ) {
      FD_LOG_WARNING(( "yucacl: GetBuilderConfig to the " FD_YUCACL_BUILDER_FMT " failed (HTTP status %u, gRPC status %u-%s): %.*s",
                       FD_YUCACL_BUILDER_ARGS( sess ), resp->h2_status, resp->grpc_status, fd_grpc_status_cstr( resp->grpc_status ),
                       (int)resp->grpc_msg_len, resp->grpc_msg ));
      sess->config_wait = 0;
      sess->tile->metrics.config[ FD_METRICS_ENUM_YUCACL_OUTCOME_V_FAIL_IDX ]++;
    }
    break;
  case FD_YUCACL_REQ_STREAM:
    sess->stream = NULL;
    FD_LOG_WARNING(( "yucacl: the " FD_YUCACL_BUILDER_FMT " %s (HTTP status %u, gRPC status %u-%s): %.*s",
                     FD_YUCACL_BUILDER_ARGS( sess ), sess->live ? "ended the session" : "refused the proof",
                     resp->h2_status, resp->grpc_status, fd_grpc_status_cstr( resp->grpc_status ), (int)resp->grpc_msg_len, resp->grpc_msg ));
    if( sess->live ) fd_yucacl_fail( sess, FD_METRICS_ENUM_YUCACL_DISCONNECT_V_STREAM_END_IDX );
    else             fd_yucacl_auth_fail( sess );
    break;
  default:
    FD_LOG_CRIT(( "unexpected request_ctx %lu", request_ctx ));
  }
}

static void
fd_yucacl_grpc_rx_timeout( void * app_ctx,
                           ulong  request_ctx,
                           int    deadline_kind ) {
  (void)deadline_kind;
  fd_yucacl_session_t * sess = app_ctx;
  FD_LOG_INFO(( "yucacl: %s to the " FD_YUCACL_BUILDER_FMT " got no answer in time",
                request_ctx==FD_YUCACL_REQ_CHALLENGE ? "GetAuthChallenge" : "GetBuilderConfig", FD_YUCACL_BUILDER_ARGS( sess ) ));
  fd_yucacl_fail( sess, FD_METRICS_ENUM_YUCACL_DISCONNECT_V_TIMEOUT_IDX );
}

/* fd_yucacl_grpc_ping_ack: the builder acknowledged our PING */

static void
fd_yucacl_grpc_ping_ack( void * app_ctx ) {
  fd_yucacl_session_t * sess = app_ctx;
  long rtt = fd_keepalive_rx( sess->keepalive, fd_yucacl_now( sess->tile ) );
  if( FD_LIKELY( rtt>0L ) ) fd_rtt_sample( sess->rtt, (float)rtt, 0.f );
  sess->tile->metrics.ping_acked[ sess->idx ]++;
}

fd_grpc_client_callbacks_t fd_yucacl_grpc_callbacks = {
  .conn_established = fd_yucacl_grpc_conn_established,
  .conn_dead        = fd_yucacl_grpc_conn_dead,
  .tx_complete      = fd_yucacl_grpc_tx_complete,
  .rx_start         = fd_yucacl_grpc_rx_start,
  .rx_msg           = fd_yucacl_grpc_rx_msg,
  .rx_end           = fd_yucacl_grpc_rx_end,
  .rx_timeout       = fd_yucacl_grpc_rx_timeout,
  .ping_ack         = fd_yucacl_grpc_ping_ack,
};
