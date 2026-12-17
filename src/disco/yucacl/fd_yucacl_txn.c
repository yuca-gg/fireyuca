/* fd_yucacl_txn.c forwards the leader's own transactions, which pack
   keeps out of the block while the builder builds it, to the active
   builder through its leader window (see fd_yucacl_private.h): reading them
   from dedup's output, queueing them, and writing the queue as
   ForwardedTransactions messages while a ForwardBundles stream takes
   one whole. */

#include "fd_yucacl_private.h"
#include "../../flamenco/runtime/fd_system_ids_pp.h"
#include "../../third_party/nanopb/pb_encode.h"

FD_STATIC_ASSERT( yuca_types_TxnSource_SOURCE_QUIC        ==FD_TXN_M_TPU_SOURCE_QUIC,   yucacl_txn_source );
FD_STATIC_ASSERT( yuca_types_TxnSource_SOURCE_UDP         ==FD_TXN_M_TPU_SOURCE_UDP,    yucacl_txn_source );
FD_STATIC_ASSERT( yuca_types_TxnSource_SOURCE_GOSSIP      ==FD_TXN_M_TPU_SOURCE_GOSSIP, yucacl_txn_source );
FD_STATIC_ASSERT( yuca_types_TxnSource_SOURCE_BLOCK_ENGINE==FD_TXN_M_TPU_SOURCE_BUNDLE, yucacl_txn_source );
FD_STATIC_ASSERT( yuca_types_TxnSource_SOURCE_SEND        ==FD_TXN_M_TPU_SOURCE_TXSEND, yucacl_txn_source );

#define LOCAL_TXN( v )   FD_METRICS_ENUM_YUCACL_LOCAL_TXN_V_##v##_IDX
#define TXN_BLOCKED( v ) FD_METRICS_ENUM_YUCACL_TXN_SEND_BLOCKED_V_##v##_IDX

int
fd_yucacl_txn_wanted( fd_yucacl_tile_t * ctx ) {
  /* Pack keeps them out of the block while the builder owns it,
     between its leader windows too, but outside a window no block of
     this leader can take one: only those of the window are read */
  if( FD_LIKELY( !ctx->txn_window_end ) ) return 0;
  fd_yucacl_session_t const * sess = ctx->active_idx!=ULONG_MAX ? &ctx->session[ ctx->active_idx ] : NULL;
  if( FD_UNLIKELY( !sess || !sess->live || !sess->stream ) ) {
    ctx->metrics.local_txn[ LOCAL_TXN( NO_SESSION ) ]++;
    return 0;
  }
  if( FD_UNLIKELY( !( sess->caps & FD_YUCACL_CAP_FORWARD_TXNS ) ) ) {
    ctx->metrics.local_txn[ LOCAL_TXN( NO_CAPABILITY ) ]++;
    return 0;
  }
  return 1;
}

/* fd_yucacl_txn_drop drops what waits, counted as reason */

static void
fd_yucacl_txn_drop( fd_yucacl_tile_t * ctx,
                    ulong              reason ) {
  ctx->metrics.local_txn[ reason ] += ctx->txn_cnt;
  ctx->txn_head = 0UL;
  ctx->txn_cnt  = 0UL;
}

void
fd_yucacl_txn_window( fd_yucacl_tile_t * ctx,
                      ulong              slot,
                      long               slot_end_ns,
                      int                owned ) {
  if( FD_UNLIKELY( !owned || !slot_end_ns ) ) {
    fd_yucacl_txn_drop( ctx, LOCAL_TXN( WINDOW_ENDED ) );
    ctx->txn_window_end = 0L;
    return;
  }
  ctx->txn_window_end = fd_long_sat_add( slot_end_ns, fd_long_if( slot%4UL==3UL, 0L, FD_YUCACL_TXN_WINDOW_GAP_NS ) );
}

void
fd_yucacl_txn_next_leader( fd_yucacl_tile_t * ctx,
                           ulong              reset_slot,
                           ulong              next_leader_slot,
                           long               now ) {
  if( FD_LIKELY( next_leader_slot==ULONG_MAX || next_leader_slot<=reset_slot || next_leader_slot-reset_slot>FD_YUCACL_FWD_LEAD_SLOTS ) ) return;
  /* The leader states follow a window under way, or one pack took back */
  if( FD_LIKELY( ctx->leader_state.slot!=ULONG_MAX && ctx->leader_state.slot/4UL>=next_leader_slot/4UL ) ) return;
  if( FD_UNLIKELY( !ctx->status || ctx->active_idx==ULONG_MAX ||
                   fd_yucacl_status_query( ctx->status )!=FD_YUCACL_STATUS_OVERRIDE_ACTIVE ) ) return;
  /* Until that slot's first leader state, or a slot past it: replay's
     next message moves it on */
  long early_ns = (long)( next_leader_slot-reset_slot+1UL )*FD_YUCACL_TXN_EARLY_SLOT_NS;
  ctx->txn_window_end = fd_long_max( ctx->txn_window_end, fd_long_sat_add( now, early_ns ) );
}

void
fd_yucacl_txn_window_step( fd_yucacl_tile_t * ctx,
                           long               now ) {
  if( FD_LIKELY( !ctx->txn_window_end || now<ctx->txn_window_end ) ) return;
  fd_yucacl_txn_drop( ctx, LOCAL_TXN( WINDOW_ENDED ) );
  ctx->txn_window_end = 0L;
}

long
fd_yucacl_txn_deadline( fd_yucacl_tile_t const * ctx ) {
  return ctx->txn_window_end ? ctx->txn_window_end : LONG_MAX;
}

/* fd_yucacl_txn_is_simple_vote: one or two signatures, a legacy
   message, and one instruction, of the vote program (Agave's
   is_simple_vote_transaction) */

static int
fd_yucacl_txn_is_simple_vote( fd_txn_t const * txn,
                              uchar const *    payload ) {
  static uchar const vote_program[ 32 ] = { VOTE_PROG_ID };
  if( FD_LIKELY( txn->signature_cnt>2 || txn->transaction_version!=FD_TXN_VLEGACY || txn->instr_cnt!=1 ) ) return 0;
  ulong program_id = txn->instr[ 0 ].program_id;
  return program_id<txn->acct_addr_cnt && fd_memeq( payload+txn->acct_addr_off+32UL*program_id, vote_program, 32UL );
}

void
fd_yucacl_txn_push( fd_yucacl_tile_t * ctx,
                    fd_txn_m_t const * txnm,
                    ulong              sz ) {
  /* dedup published the frag with its fd_txn_t: one that does not hold
     what it says is a producer's bug */
  ulong payload_sz = txnm->payload_sz;
  ulong txn_off    = fd_ulong_align_up( sizeof(fd_txn_m_t)+payload_sz, alignof(fd_txn_t) );
  if( FD_UNLIKELY( sz<sizeof(fd_txn_m_t) || !payload_sz || txn_off+sizeof(fd_txn_t)>sz || fd_txn_m_realized_footprint( txnm, 1, 0 )>sz ) ) {
    FD_LOG_ERR(( "dedup_resolv frag of %lu bytes does not hold its transaction (payload %lu bytes)", sz, payload_sz ));
  }
  uchar const * payload = fd_txn_m_payload_const( txnm );
  if( FD_UNLIKELY( fd_yucacl_txn_is_simple_vote( fd_txn_m_txn_t_const( txnm ), payload ) ) ) {
    ctx->metrics.local_txn[ LOCAL_TXN( VOTE ) ]++;
    return;
  }
  if( FD_UNLIKELY( payload_sz>FD_YUCACL_TXN_SZ_MAX ) ) {
    ctx->metrics.local_txn[ LOCAL_TXN( OVERSIZE ) ]++;
    return;
  }

  /* The payload goes whole at wpos, or at the start of txn_data if it
     would cross its end (the bytes skipped are free once the entry
     before them goes).  The oldest make room: evicting the head frees
     the bytes up to the next entry's payload. */
  ulong pos = ctx->txn_wpos;
  ulong rem = FD_YUCACL_TXN_QUEUE_BYTES - pos%FD_YUCACL_TXN_QUEUE_BYTES;
  if( FD_UNLIKELY( payload_sz>rem ) ) pos += rem;
  while( FD_UNLIKELY( ctx->txn_cnt==FD_YUCACL_TXN_QUEUE_DEPTH ||
                      ( ctx->txn_cnt && pos+payload_sz-ctx->txn_queue[ ctx->txn_head ].off>FD_YUCACL_TXN_QUEUE_BYTES ) ) ) {
    ctx->txn_head = (ctx->txn_head+1UL) & (FD_YUCACL_TXN_QUEUE_DEPTH-1UL);
    ctx->txn_cnt--;
    ctx->metrics.local_txn[ LOCAL_TXN( QUEUE_FULL ) ]++;
  }
  fd_yucacl_txn_t * t = &ctx->txn_queue[ (ctx->txn_head+ctx->txn_cnt) & (FD_YUCACL_TXN_QUEUE_DEPTH-1UL) ];
  t->off    = pos;
  t->rx_ns  = txnm->first_seen_nanos;
  t->sz     = (ushort)payload_sz;
  t->source = (uchar)fd_ulong_if( txnm->source_tpu<=FD_TXN_M_TPU_SOURCE_TXSEND, txnm->source_tpu, yuca_types_TxnSource_SOURCE_OTHER );
  fd_memcpy( ctx->txn_data+pos%FD_YUCACL_TXN_QUEUE_BYTES, payload, payload_sz );
  ctx->txn_wpos = pos+payload_sz;
  ctx->txn_cnt++;
  ctx->txn_step_due = 1;
}

void
fd_yucacl_txn_flush( fd_yucacl_tile_t * ctx ) {
  fd_yucacl_txn_drop( ctx, LOCAL_TXN( NO_SESSION ) );
  ctx->txn_window_end = 0L;
}

int
fd_yucacl_txn_step_due( fd_yucacl_tile_t const * ctx ) {
  if( FD_LIKELY( !ctx->txn_step_due ) ) return 0;
  if( FD_UNLIKELY( ctx->txn_cnt>=FD_YUCACL_TXN_PER_MSG || !ctx->txn_in_mcache ) ) return 1;
  /* as fd_yucacl_order_drained: a frag to read only if the line holds
     exactly the next seq */
  ulong e = ctx->txn_in_seq;
  return FD_VOLATILE_CONST( ctx->txn_in_mcache[ fd_mcache_line_idx( e, fd_mcache_depth( ctx->txn_in_mcache ) ) ].seq )!=e;
}

/* fd_yucacl_txn_fields encodes the fields of the ForwardedTransaction
   of t, its age measured to now.  fd_yucacl_txn_body encodes the
   ForwardedTransactions of the first cnt of the queue.  Both to a
   sizing stream too. */

static void
fd_yucacl_txn_fields( pb_ostream_t *           os,
                      fd_yucacl_tile_t const * ctx,
                      fd_yucacl_txn_t const *  t,
                      long                     now ) {
  ulong age_us = t->rx_ns ? fd_ulong_min( (ulong)fd_long_max( now-t->rx_ns, 0L )/1000UL, UINT_MAX ) : 0UL;
  pb_encode_tag   ( os, PB_WT_STRING, yuca_types_ForwardedTransaction_data_tag );
  pb_encode_string( os, ctx->txn_data+t->off%FD_YUCACL_TXN_QUEUE_BYTES, t->sz );
  if( t->source ) {
    pb_encode_tag   ( os, PB_WT_VARINT, yuca_types_ForwardedTransaction_source_tag );
    pb_encode_varint( os, t->source );
  }
  if( age_us ) {
    pb_encode_tag   ( os, PB_WT_VARINT, yuca_types_ForwardedTransaction_age_us_tag );
    pb_encode_varint( os, age_us );
  }
}

static void
fd_yucacl_txn_body( pb_ostream_t *           os,
                    fd_yucacl_tile_t const * ctx,
                    ulong                    cnt,
                    long                     now ) {
  for( ulong i=0UL; i<cnt; i++ ) {
    fd_yucacl_txn_t const * t = &ctx->txn_queue[ (ctx->txn_head+i) & (FD_YUCACL_TXN_QUEUE_DEPTH-1UL) ];
    pb_ostream_t sizing = PB_OSTREAM_SIZING;
    fd_yucacl_txn_fields( &sizing, ctx, t, now );
    pb_encode_tag   ( os, PB_WT_STRING, yuca_types_ForwardedTransactions_txns_tag );
    pb_encode_varint( os, sizing.bytes_written );
    fd_yucacl_txn_fields( os, ctx, t, now );
  }
}

int
fd_yucacl_txn_step( fd_yucacl_session_t * sess,
                    long                  now ) {
  fd_yucacl_tile_t * ctx = sess->tile;
  if( FD_LIKELY( !ctx->txn_cnt || sess->idx!=ctx->active_idx || !sess->live || !sess->stream ) ) return 0;
  if( FD_UNLIKELY( !( sess->caps & FD_YUCACL_CAP_FORWARD_TXNS ) ) ) { /* the builder's last heartbeat dropped it */
    fd_yucacl_txn_drop( ctx, LOCAL_TXN( NO_CAPABILITY ) );
    return 0;
  }

  /* As many as a message takes: never one held back to fill it, and
     the first always (FD_YUCACL_TXN_ENC_MAX) */
  ulong cnt = 0UL;
  for( ulong bound=4UL; cnt<fd_ulong_min( ctx->txn_cnt, FD_YUCACL_TXN_PER_MSG ); cnt++ ) {
    bound += 14UL+ctx->txn_queue[ (ctx->txn_head+cnt) & (FD_YUCACL_TXN_QUEUE_DEPTH-1UL) ].sz;
    if( bound>FD_YUCACL_TXN_MSG_MAX ) break;
  }

  pb_ostream_t sizing = PB_OSTREAM_SIZING;
  fd_yucacl_txn_body( &sizing, ctx, cnt, now );
  pb_ostream_t os = pb_ostream_from_buffer( ctx->txn_pb, sizeof(ctx->txn_pb) );
  pb_encode_tag   ( &os, PB_WT_STRING, yuca_api_ForwardBundlesMessage_forwarded_transactions_tag );
  pb_encode_varint( &os, sizing.bytes_written );
  fd_yucacl_txn_body( &os, ctx, cnt, now );
  if( FD_UNLIKELY( os.errmsg ) ) FD_LOG_CRIT(( "yucacl: %lu transactions do not encode: %s", cnt, os.errmsg )); /* bounded by FD_YUCACL_TXN_MSG_MAX */

  for( ulong k=0UL; k<ctx->bundle_stream_cnt; k++ ) {
    ulong                 i = (ctx->txn_next+k) % ctx->bundle_stream_cnt;
    fd_grpc_h2_stream_t * s = sess->bundle_stream[ i ];
    if( FD_UNLIKELY( !s ) ) continue;
    int fits = fd_grpc_client_stream_send_fits( sess->grpc_client, s, os.bytes_written, FD_YUCACL_BUNDLE_CONN_RESERVE );
    if( FD_UNLIKELY( fits<0 ) ) { /* this stream's window: try the next */
      ctx->metrics.txn_send_blocked[ TXN_BLOCKED( STREAM_WINDOW ) ]++;
      continue;
    }
    if( FD_UNLIKELY( !fits ) ) {
      ctx->metrics.txn_send_blocked[ fd_grpc_client_stream_send_is_blocked( sess->grpc_client ) ? TXN_BLOCKED( BUSY ) : TXN_BLOCKED( CONN_WINDOW ) ]++;
      return 0;
    }
    if( FD_UNLIKELY( !fd_grpc_client_stream_send_msg1( sess->grpc_client, s, ctx->txn_pb, os.bytes_written ) ) ) return 0;
    ctx->txn_next = i+1UL;
    ctx->txn_head = (ctx->txn_head+cnt) & (FD_YUCACL_TXN_QUEUE_DEPTH-1UL);
    ctx->txn_cnt -= cnt;
    ctx->metrics.local_txn[ LOCAL_TXN( FORWARDED ) ] += cnt;
    return 1;
  }
  return 0;
}
