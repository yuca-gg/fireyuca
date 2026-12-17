/* fd_yucacl_batch.c takes the active builder's batches to verify, and
   moves the block between the builder and pack (see
   fd_yucacl_private.h). */

#include "fd_yucacl_private.h"
#include "../../third_party/nanopb/pb_decode.h"
#include "../../tango/fseq/fd_fseq.h"

/* fd_yucacl_batch_t is an AtomicTxnBatch as decoded, before it is
   checked.  The payloads point into the message. */

struct fd_yucacl_batch {
  uint          seq_id;
  ulong         max_schedule_slot;
  int           broken;       /* its protobuf did not decode: nothing to answer it by */
  int           deser;        /* it is answered with deser_index and deser_reason */
  uchar         deser_index;
  uchar         deser_reason;
  int           revert_on_error;
  ulong         packet_cnt;
  uchar const * payload   [ FD_YUCACL_TXN_MAX ];
  ushort        payload_sz[ FD_YUCACL_TXN_MAX ];
};

typedef struct fd_yucacl_batch fd_yucacl_batch_t;

static void
fd_yucacl_batch_deser( fd_yucacl_batch_t * b,
                       ulong               idx,
                       uchar               reason ) {
  if( b->deser ) return; /* the first reason wins */
  b->deser        = 1;
  b->deser_index  = (uchar)idx;
  b->deser_reason = reason;
}

/* fd_yucacl_packet_decode decodes a Packet into b, a batch at most
   FD_YUCACL_TXN_MAX packets of at most FD_TPU_MTU bytes, all of one
   revert_on_error (a missing flag is false).  Returns 0 if its protobuf
   does not decode. */

static int
fd_yucacl_packet_decode( pb_istream_t *      s,
                         fd_yucacl_batch_t * b ) {
  uchar const * data      = NULL;
  ulong         data_sz   = 0UL;
  int           revert    = 0;
  while( s->bytes_left ) {
    pb_wire_type_t wt;
    uint32_t       tag;
    bool           eof;
    if( FD_UNLIKELY( !pb_decode_tag( s, &wt, &tag, &eof ) || !tag ) ) return 0;
    if( tag==yuca_types_Packet_data_tag && wt==PB_WT_STRING ) {
      pb_istream_t d;
      if( FD_UNLIKELY( !pb_make_string_substream( s, &d ) ) ) return 0;
      data    = d.state;
      data_sz = d.bytes_left;
      if( FD_UNLIKELY( !pb_close_string_substream( s, &d ) ) ) return 0;
    } else if( tag==yuca_types_Packet_meta_tag && wt==PB_WT_STRING ) {
      pb_istream_t m;
      if( FD_UNLIKELY( !pb_make_string_substream( s, &m ) ) ) return 0;
      yuca_types_Meta meta = yuca_types_Meta_init_zero;
      int ok = pb_decode( &m, &yuca_types_Meta_msg, &meta );
      if( FD_UNLIKELY( !pb_close_string_substream( s, &m ) || !ok ) ) return 0;
      revert = meta.has_flags && meta.flags.revert_on_error;
    } else if( FD_UNLIKELY( !pb_skip_field( s, wt ) ) ) {
      return 0;
    }
  }

  if( FD_UNLIKELY( b->packet_cnt>=FD_YUCACL_TXN_MAX ) ) {
    fd_yucacl_batch_deser( b, 0UL, yuca_types_DeserializationErrorReason_SANITIZE_ERROR );
    return 1;
  }
  if( FD_UNLIKELY( data_sz>FD_TPU_MTU ) ) {
    fd_yucacl_batch_deser( b, b->packet_cnt, yuca_types_DeserializationErrorReason_INCONSISTENT_BUNDLE );
    return 1;
  }
  if( FD_UNLIKELY( b->packet_cnt && revert!=b->revert_on_error ) ) {
    fd_yucacl_batch_deser( b, 0UL, yuca_types_DeserializationErrorReason_INCONSISTENT_BUNDLE );
    return 1;
  }
  b->revert_on_error              = revert;
  b->payload   [ b->packet_cnt ] = data;
  b->payload_sz[ b->packet_cnt ] = (ushort)data_sz;
  b->packet_cnt++;
  return 1;
}

/* fd_yucacl_batch_decode decodes an AtomicTxnBatch into b.  A protobuf
   that breaks leaves b broken. */

static void
fd_yucacl_batch_decode( pb_istream_t *      s,
                        fd_yucacl_batch_t * b ) {
  memset( b, 0, sizeof(fd_yucacl_batch_t) );
  while( s->bytes_left ) {
    pb_wire_type_t wt;
    uint32_t       tag;
    bool           eof;
    if( FD_UNLIKELY( !pb_decode_tag( s, &wt, &tag, &eof ) || !tag ) ) { b->broken = 1; return; }
    if( tag==yuca_types_AtomicTxnBatch_seq_id_tag && wt==PB_WT_VARINT ) {
      uint64_t v;
      if( FD_UNLIKELY( !pb_decode_varint( s, &v ) || v>UINT_MAX ) ) { b->broken = 1; return; }
      b->seq_id = (uint)v;
    } else if( tag==yuca_types_AtomicTxnBatch_max_schedule_slot_tag && wt==PB_WT_VARINT ) {
      uint64_t v;
      if( FD_UNLIKELY( !pb_decode_varint( s, &v ) ) ) { b->broken = 1; return; }
      b->max_schedule_slot = (ulong)v;
    } else if( tag==yuca_types_AtomicTxnBatch_packets_tag && wt==PB_WT_STRING ) {
      pb_istream_t p;
      if( FD_UNLIKELY( !pb_make_string_substream( s, &p ) ) ) { b->broken = 1; return; }
      int ok = fd_yucacl_packet_decode( &p, b );
      if( FD_UNLIKELY( !pb_close_string_substream( s, &p ) || !ok ) ) { b->broken = 1; return; }
    } else if( FD_UNLIKELY( !pb_skip_field( s, wt ) ) ) {
      b->broken = 1;
      return;
    }
  }
}

/* fd_yucacl_field finds field tag, length delimited, in s and opens it
   as sub.  Returns 1 if found, 0 if not, -1 if s does not decode. */

static int
fd_yucacl_field( pb_istream_t * s,
                 uint32_t       want,
                 pb_istream_t * sub ) {
  while( s->bytes_left ) {
    pb_wire_type_t wt;
    uint32_t       tag;
    bool           eof;
    if( FD_UNLIKELY( !pb_decode_tag( s, &wt, &tag, &eof ) || !tag ) ) return -1;
    if( tag==want && wt==PB_WT_STRING ) return pb_make_string_substream( s, sub ) ? 1 : -1;
    if( FD_UNLIKELY( !pb_skip_field( s, wt ) ) ) return -1;
  }
  return 0;
}

static void
fd_yucacl_batch_answer( fd_yucacl_session_t *     sess,
                        fd_yucacl_batch_t const * b,
                        fd_yucacl_result_t        res,
                        ulong                     rx_idx ) {
  fd_yucacl_tile_t * ctx = sess->tile;
  ctx->metrics.batch_rx[ rx_idx ]++;
  res.seq_id        = b->seq_id;
  res.scheduler_gen = sess->scheduler_gen;
  res.slot          = b->max_schedule_slot;
  res.txn_cnt       = (uchar)b->packet_cnt;
  fd_yucacl_result_enqueue( ctx, &res );
}

/* fd_yucacl_batch_take checks a decoded batch and queues it for verify,
   or answers it */

static void
fd_yucacl_batch_take( fd_yucacl_session_t *     sess,
                      fd_yucacl_batch_t const * b,
                      long                      now ) {
  fd_yucacl_tile_t * ctx = sess->tile;
  fd_yucacl_residence_stamp( sess, b->seq_id, now );
  fd_yucacl_result_t res = fd_yucacl_result_base( 0U, 0, 0UL, 0 );

  if( FD_UNLIKELY( sess->idx!=ctx->active_idx ) ) {
    /* The builder does not build: a standby, or not live */
    res.scheduling_error = yuca_types_SchedulingError_OUTSIDE_LEADER_SLOT;
    fd_yucacl_batch_answer( sess, b, res, FD_METRICS_ENUM_YUCACL_BATCH_RX_V_NOT_ACTIVE_IDX );
    return;
  }
  if( FD_UNLIKELY( ctx->leader_state.slot!=ULONG_MAX && b->max_schedule_slot<ctx->leader_state.slot ) ) {
    res.scheduling_error = yuca_types_SchedulingError_OUTSIDE_LEADER_SLOT;
    fd_yucacl_batch_answer( sess, b, res, FD_METRICS_ENUM_YUCACL_BATCH_RX_V_STALE_IDX );
    return;
  }
  if( FD_UNLIKELY( b->max_schedule_slot<=ctx->reclaim_until && ctx->reclaim_until ) ) {
    /* A slot of a leader window pack took back: it packs it itself */
    res.scheduling_error = yuca_types_SchedulingError_OUTSIDE_LEADER_SLOT;
    fd_yucacl_batch_answer( sess, b, res, FD_METRICS_ENUM_YUCACL_BATCH_RX_V_RECLAIMED_IDX );
    return;
  }
  if( FD_UNLIKELY( ctx->leader_state.slot!=ULONG_MAX && b->max_schedule_slot==ctx->leader_state.slot && !ctx->leader_owned ) ) {
    /* The slot under way is not its builder's (the builder became
       active during it, or the slot opened with the block pack's): it
       builds from the next one */
    res.scheduling_error = yuca_types_SchedulingError_OUTSIDE_LEADER_SLOT;
    fd_yucacl_batch_answer( sess, b, res, FD_METRICS_ENUM_YUCACL_BATCH_RX_V_NOT_OWNED_IDX );
    return;
  }
  if( FD_UNLIKELY( b->deser ) ) {
    res.batch_err    = FD_YUCACL_BATCH_ERR_DESER;
    res.deser_index  = b->deser_index;
    res.deser_reason = b->deser_reason;
    fd_yucacl_batch_answer( sess, b, res, FD_METRICS_ENUM_YUCACL_BATCH_RX_V_MALFORMED_IDX );
    return;
  }
  if( FD_UNLIKELY( !b->packet_cnt ) ) {
    res.batch_err    = FD_YUCACL_BATCH_ERR_DESER;
    res.deser_reason = yuca_types_DeserializationErrorReason_EMPTY;
    fd_yucacl_batch_answer( sess, b, res, FD_METRICS_ENUM_YUCACL_BATCH_RX_V_EMPTY_IDX );
    return;
  }
  /* Only an atomic batch holds more than one transaction (as in
     jito-solana): one that is not runs as independent transactions,
     and the builder sends each of those alone */
  if( FD_UNLIKELY( !b->revert_on_error && b->packet_cnt>1UL ) ) {
    res.batch_err    = FD_YUCACL_BATCH_ERR_DESER;
    res.deser_reason = yuca_types_DeserializationErrorReason_INCONSISTENT_BUNDLE;
    fd_yucacl_batch_answer( sess, b, res, FD_METRICS_ENUM_YUCACL_BATCH_RX_V_NOT_ATOMIC_IDX );
    return;
  }

  /* A transaction that does not parse goes on: verify fails it and pack
     answers its batch */
  uchar  txn_t   [ FD_YUCACL_TXN_MAX ][ FD_TXN_MAX_SZ ] __attribute__((aligned(alignof(fd_txn_t))));
  ushort txn_t_sz[ FD_YUCACL_TXN_MAX ];
  for( ulong i=0UL; i<b->packet_cnt; i++ ) {
    txn_t_sz[ i ] = (ushort)fd_txn_parse( b->payload[ i ], b->payload_sz[ i ], txn_t[ i ], NULL );
  }

  if( FD_UNLIKELY( FD_YUCACL_PENDING_MAX-ctx->pending_cnt<b->packet_cnt ) ) {
    res.scheduling_error = yuca_types_SchedulingError_CONTAINER_FULL;
    fd_yucacl_batch_answer( sess, b, res, FD_METRICS_ENUM_YUCACL_BATCH_RX_V_NO_ROOM_IDX );
    return;
  }
  for( ulong i=0UL; i<b->packet_cnt; i++ ) {
    fd_yucacl_pending_t * p = &ctx->pending[ (ctx->pending_head+ctx->pending_cnt) % FD_YUCACL_PENDING_MAX ];
    p->rx_ns             = now;
    p->max_schedule_slot = b->max_schedule_slot;
    p->seq_id            = b->seq_id;
    p->scheduler_gen     = sess->scheduler_gen;
    p->payload_sz        = b->payload_sz[ i ];
    p->txn_t_sz          = txn_t_sz[ i ];
    p->batch_idx         = (uchar)i;
    p->batch_cnt         = (uchar)b->packet_cnt;
    p->revert_on_error   = (uchar)b->revert_on_error;
    fd_memcpy( p->payload, b->payload[ i ], b->payload_sz[ i ] );
    fd_memcpy( p->txn_t,   txn_t[ i ],      txn_t_sz[ i ]     );
    ctx->pending_cnt++;
  }
  fd_yucacl_ingress_batch( ctx, b->max_schedule_slot, now, b->packet_cnt );
}

void
fd_yucacl_batch_rx( fd_yucacl_session_t * sess,
                    uchar const *         msg,
                    ulong                 sz,
                    long                  now ) {
  fd_yucacl_tile_t * ctx = sess->tile;
  ctx->metrics.batch_msg_rx++;

  /* SchedulerResponse.v0.multiple_atomic_txn_batch.batches, staged whole
     first: a message that breaks is dropped whole */
  pb_istream_t      s = pb_istream_from_buffer( msg, sz );
  pb_istream_t      v0, multi;
  fd_yucacl_batch_t batch[ FD_YUCACL_BATCH_MSG_MAX ];
  ulong             batch_cnt = 0UL;
  int               ok = fd_yucacl_field( &s,  yuca_api_SchedulerResponse_v0_tag,                          &v0    )==1 &&
                         fd_yucacl_field( &v0, yuca_api_SchedulerResponseV0_multiple_atomic_txn_batch_tag, &multi )==1;
  while( ok && multi.bytes_left ) {
    pb_istream_t b;
    int found = fd_yucacl_field( &multi, yuca_types_MultipleAtomicTxnBatch_batches_tag, &b );
    if( found==0 ) break;
    if( found<0 || batch_cnt==FD_YUCACL_BATCH_MSG_MAX ) { ok = 0; break; }
    fd_yucacl_batch_decode( &b, &batch[ batch_cnt ] );
    ok = pb_close_string_substream( &multi, &b );
    batch_cnt++;
  }
  if( FD_UNLIKELY( !ok ) ) {
    FD_LOG_WARNING(( "yucacl: dropping a MultipleAtomicTxnBatch of builder %lu: it does not decode, or holds over %lu batches", sess->idx, FD_YUCACL_BATCH_MSG_MAX ));
    ctx->metrics.malformed++;
    return;
  }

  for( ulong i=0UL; i<batch_cnt; i++ ) {
    fd_yucacl_batch_t const * b = &batch[ i ];
    if( FD_UNLIKELY( b->broken ) ) {
      /* A batch whose protobuf broke cannot be answered reliably */
      FD_LOG_WARNING(( "yucacl: dropping an AtomicTxnBatch of builder %lu: it does not decode", sess->idx ));
      ctx->metrics.batch_rx[ FD_METRICS_ENUM_YUCACL_BATCH_RX_V_MALFORMED_IDX ]++;
      continue;
    }
    fd_yucacl_batch_take( sess, b, now );
  }
}

int
fd_yucacl_batch_drain( fd_yucacl_tile_t *  ctx,
                       fd_stem_context_t * stem ) {
  if( FD_UNLIKELY( !ctx->pending_cnt || !ctx->status || !( fd_yucacl_status_query( ctx->status ) & FD_YUCACL_STATUS_OVERRIDE_ACTIVE ) ) ) return 0;
  fd_yucacl_session_t const * active = ctx->active_idx!=ULONG_MAX ? &ctx->session[ ctx->active_idx ] : NULL;
  ulong cnt = 0UL;
  int   busy = 0;
  while( ctx->pending_cnt ) {
    fd_yucacl_pending_t const * head = &ctx->pending[ ctx->pending_head ];
    ulong batch_cnt = head->batch_cnt;
    FD_TEST( !head->batch_idx && batch_cnt<=ctx->pending_cnt );

    /* A batch of a builder that is no longer the active one is dropped
       unanswered, as pack drops the pending ones of a retired
       generation: the builder sends again what gets no answer */
    if( FD_UNLIKELY( !active || head->scheduler_gen!=active->scheduler_gen ) ) {
      ctx->pending_head = (ctx->pending_head+batch_cnt) % FD_YUCACL_PENDING_MAX;
      ctx->pending_cnt -= batch_cnt;
      ctx->metrics.batch_rx[ FD_METRICS_ENUM_YUCACL_BATCH_RX_V_RETIRED_IDX ]++;
      busy = 1;
      continue;
    }
    if( FD_UNLIKELY( cnt+batch_cnt>FD_YUCACL_DRAIN_MAX ) ) break;

    for( ulong i=0UL; i<batch_cnt; i++ ) {
      fd_yucacl_pending_t const * p = &ctx->pending[ ctx->pending_head ];
      fd_txn_m_t * txnm = fd_chunk_to_laddr( ctx->verify_out.mem, ctx->verify_out.chunk );
      *txnm = (fd_txn_m_t){
        .payload_sz       = p->payload_sz,
        .txn_t_sz         = p->txn_t_sz,
        .source_tpu       = FD_TXN_M_TPU_SOURCE_YUCA,
        .first_seen_nanos = p->rx_ns,
        .yucacl = {
          /* Pack takes an atomic batch as a bundle: bundle_id 0 is none */
          .bundle_id         = p->revert_on_error ? (ulong)p->seq_id+1UL : 0UL,
          .bundle_txn_cnt    = p->revert_on_error && !p->batch_idx ? (ulong)p->batch_cnt : 0UL,
          .max_schedule_slot = p->max_schedule_slot,
          .seq_id            = p->seq_id,
          .scheduler_gen     = p->scheduler_gen,
          .ownership_gen     = ctx->ownership_gen,
          .txn_cnt           = p->batch_cnt,
          .batch_idx         = p->batch_idx,
          .revert_on_error   = !!p->revert_on_error
        }
      };
      fd_memcpy( fd_txn_m_payload( txnm ), p->payload, p->payload_sz );
      if( FD_LIKELY( p->txn_t_sz ) ) fd_memcpy( fd_txn_m_txn_t( txnm ), p->txn_t, p->txn_t_sz );
      ulong sz = fd_txn_m_realized_footprint( txnm, !!p->txn_t_sz, 0 );
      fd_stem_publish( stem, ctx->verify_out.idx, 0UL, ctx->verify_out.chunk, sz, 0UL, 0UL, fd_frag_meta_ts_comp( fd_tickcount() ) );
      ctx->verify_out.chunk = fd_dcache_compact_next( ctx->verify_out.chunk, sz, ctx->verify_out.chunk0, ctx->verify_out.wmark );
      ctx->pending_head = (ctx->pending_head+1UL) % FD_YUCACL_PENDING_MAX;
      ctx->pending_cnt--;
      ctx->metrics.txn_published++;
    }
    ctx->metrics.batch_rx[ FD_METRICS_ENUM_YUCACL_BATCH_RX_V_PUBLISHED_IDX ]++;
    ctx->metrics.atomic_batch_published += head->revert_on_error;
    cnt += batch_cnt;
    busy = 1;
  }
  return busy;
}

/* The block *************************************************************/

/* fd_yucacl_block_new_gen starts a new ownership generation: pack
   retires the pending batches of the older ones (the low bit, until it
   acknowledges), and what waits for verify goes now. */

static void
fd_yucacl_block_new_gen( fd_yucacl_tile_t * ctx ) {
  ctx->ownership_gen++;
  if( FD_UNLIKELY( !ctx->ownership_gen ) ) ctx->ownership_gen++;
  ctx->gen_retired = 1;
  while( ctx->pending_cnt ) {
    ulong batch_cnt = ctx->pending[ ctx->pending_head ].batch_cnt;
    ctx->pending_head = (ctx->pending_head+batch_cnt) % FD_YUCACL_PENDING_MAX;
    ctx->pending_cnt -= batch_cnt;
    ctx->metrics.batch_rx[ FD_METRICS_ENUM_YUCACL_BATCH_RX_V_RETIRED_IDX ]++;
  }
  FD_HW_MFENCE_ST();
  fd_fseq_update( ctx->gen, ((ulong)ctx->ownership_gen<<1) | 1UL );
}

void
fd_yucacl_block_release( fd_yucacl_tile_t * ctx ) {
  if( FD_UNLIKELY( !ctx->status ) ) return;
  if( FD_LIKELY( !( fd_yucacl_status_query( ctx->status ) & FD_YUCACL_STATUS_OVERRIDE_ACTIVE ) ) ) return;
  (void)FD_ATOMIC_CAS( ctx->status, FD_YUCACL_STATUS_OVERRIDE_ACTIVE, FD_YUCACL_STATUS_OVERRIDE_ACTIVE|FD_YUCACL_STATUS_RELEASING );
  if( !ctx->gen_retired ) fd_yucacl_block_new_gen( ctx );
}

int
fd_yucacl_block_own( fd_yucacl_tile_t * ctx ) {
  if( FD_UNLIKELY( !ctx->status ) ) return 0;
  int  active = ctx->active_idx!=ULONG_MAX;
  int  owned  = !!( fd_yucacl_status_query( ctx->status ) & FD_YUCACL_STATUS_OVERRIDE_ACTIVE );
  if( FD_UNLIKELY( owned && !active ) ) fd_yucacl_block_release( ctx );

  /* Pack retires the older generations' pending batches before the
     block moves on */
  if( FD_UNLIKELY( ctx->gen_retired && fd_fseq_query( ctx->gen )!=((ulong)ctx->ownership_gen<<1) ) ) return 1;
  FD_HW_MFENCE_LD();

  ulong const ar = FD_YUCACL_STATUS_OVERRIDE_ACTIVE|FD_YUCACL_STATUS_RELEASING;
  if( !active ) {
    if( FD_UNLIKELY( owned && FD_ATOMIC_CAS( ctx->status, ar, 0UL )==ar ) ) {
      ctx->metrics.release++;
      FD_LOG_NOTICE(( "yucacl: the block is back with pack" ));
    }
    return 0;
  }
  if( owned ) {
    /* A release the next active session takes back: pack never left
       client mode, the new builder's batches go on */
    (void)FD_ATOMIC_CAS( ctx->status, ar, FD_YUCACL_STATUS_OVERRIDE_ACTIVE );
  } else {
    /* The builder takes the block once gossip advertises its TPU */
    if( FD_UNLIKELY( fd_yucacl_tpu_advert( ctx )==FD_YUCACL_ADVERT_PENDING ) ) return 1;
    if( FD_LIKELY( FD_ATOMIC_CAS( ctx->status, 0UL, FD_YUCACL_STATUS_OVERRIDE_ACTIVE )==0UL ) ) {
      ctx->metrics.takeover++;
      FD_LOG_NOTICE(( "yucacl: the builder %lu builds the block, from the next leader slot pack opens", ctx->active_idx ));
    }
  }
  /* What it sends from now on is of this generation: the next release
     starts another */
  if( FD_LIKELY( fd_yucacl_status_query( ctx->status )==FD_YUCACL_STATUS_OVERRIDE_ACTIVE ) ) ctx->gen_retired = 0;
  return 0;
}

/* fd_yucacl_scheduler_gen_next gives sess a scheduler_gen neither
   session has */

static void
fd_yucacl_scheduler_gen_next( fd_yucacl_tile_t *    ctx,
                              fd_yucacl_session_t * sess ) {
  do ctx->scheduler_gen_last++;
  while( !ctx->scheduler_gen_last ||
         ctx->scheduler_gen_last==ctx->session[ 0 ].scheduler_gen ||
         ctx->scheduler_gen_last==ctx->session[ 1 ].scheduler_gen );
  sess->scheduler_gen = ctx->scheduler_gen_last;
}

void
fd_yucacl_session_new_gen( fd_yucacl_session_t * sess ) {
  fd_yucacl_tile_t * ctx = sess->tile;
  fd_yucacl_scheduler_gen_next( ctx, sess );
  ctx->metrics.result_dropped[ FD_METRICS_ENUM_YUCACL_RESULT_DROP_V_STALE_IDX ] += sess->result_cnt;
  sess->result_head = 0UL;
  sess->result_cnt  = 0UL;
}

void
fd_yucacl_block_new_identity( fd_yucacl_tile_t * ctx ) {
  for( ulong i=0UL; i<ctx->session_cnt; i++ ) fd_yucacl_session_new_gen( &ctx->session[ i ] );
  if( FD_LIKELY( ctx->status ) && !ctx->gen_retired ) fd_yucacl_block_new_gen( ctx );
}

void
fd_yucacl_block_init( fd_yucacl_tile_t * ctx ) {
  for( ulong i=0UL; i<ctx->session_cnt; i++ ) fd_yucacl_scheduler_gen_next( ctx, &ctx->session[ i ] );
  if( FD_UNLIKELY( !ctx->status ) ) return;
  ctx->ownership_gen = 0;
  ctx->gen_retired   = 0;
  fd_fseq_update( ctx->gen,    0UL );
  fd_fseq_update( ctx->status, 0UL );
}
