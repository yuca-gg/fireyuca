/* fd_yucacl_results.c sends each builder the results of its batches
   (see fd_yucacl_private.h). */

#include "fd_yucacl_private.h"
#include "../../ballet/pb/fd_pb_wire.h"

fd_yucacl_session_t *
fd_yucacl_result_session( fd_yucacl_tile_t * ctx,
                          ushort             gen ) {
  fd_yucacl_session_t * sess = NULL;
  for( ulong i=0UL; i<ctx->session_cnt; i++ ) {
    if( FD_LIKELY( ctx->session[ i ].scheduler_gen==gen ) ) sess = &ctx->session[ i ];
  }
  return sess;
}

int
fd_yucacl_result_hold( fd_yucacl_tile_t * ctx,
                       ulong              in_idx,
                       ulong              seq,
                       ushort             gen ) {
  fd_yucacl_session_t const * sess = fd_yucacl_result_session( ctx, gen );
  if( FD_LIKELY( !sess || sess->result_cnt<FD_YUCACL_RESULT_MAX || !sess->stream || !sess->live ) ) {
    ctx->result_held_seq[ in_idx ] = ULONG_MAX;
    return 0;
  }
  long now = fd_yucacl_now( ctx );
  if( FD_UNLIKELY( ctx->result_held_seq[ in_idx ]!=seq ) ) {
    ctx->result_held_seq  [ in_idx ] = seq;
    ctx->result_held_since[ in_idx ] = now;
    ctx->metrics.result_backpressured++;
  }
  if( FD_LIKELY( now-ctx->result_held_since[ in_idx ]<FD_YUCACL_RESULT_HOLD_NS ) ) return -1;
  ctx->result_held_seq[ in_idx ] = ULONG_MAX; /* taken: a hold left marked would stop the clock of a held COMMITTED (fd_yucacl_order_hold) */
  return 0;
}

void
fd_yucacl_result_enqueue( fd_yucacl_tile_t *         ctx,
                          fd_yucacl_result_t const * res ) {
  fd_yucacl_session_t * sess = fd_yucacl_result_session( ctx, res->scheduler_gen );
  if( FD_UNLIKELY( !sess ) ) {
    ctx->metrics.result_dropped[ FD_METRICS_ENUM_YUCACL_RESULT_DROP_V_STALE_IDX ]++;
    return;
  }

  /* A batch has one result; one answered twice keeps the first (newest
     first: a repeat comes close behind) */
  for( ulong i=sess->result_cnt; i>0UL; i-- ) {
    fd_yucacl_result_t const * q = &sess->result[ (sess->result_head+i-1UL) % FD_YUCACL_RESULT_MAX ];
    if( FD_UNLIKELY( q->seq_id==res->seq_id && q->slot==res->slot ) ) return;
  }

  if( FD_UNLIKELY( sess->result_cnt==FD_YUCACL_RESULT_MAX ) ) {
    FD_LOG_WARNING(( "yucacl: dropping the result of batch %u of builder %lu: %lu results wait already", res->seq_id, sess->idx, FD_YUCACL_RESULT_MAX ));
    ctx->metrics.result_dropped[ FD_METRICS_ENUM_YUCACL_RESULT_DROP_V_QUEUE_FULL_IDX ]++;
    if( sess->stream && sess->live ) fd_yucacl_fail( sess, FD_METRICS_ENUM_YUCACL_DISCONNECT_V_RESULT_DROPPED_IDX );
    return;
  }
  ulong i = (sess->result_head+sess->result_cnt) % FD_YUCACL_RESULT_MAX;
  sess->result        [ i ] = *res;
  sess->result_read_ns[ i ] = fd_yucacl_now( ctx );
  sess->result_cnt++;
  ctx->result_queue_peak = fd_ulong_max( ctx->result_queue_peak, sess->result_cnt );
}

/* fd_yucacl_residence_us is the microseconds from the arrival of res's
   batch to now, saturated, 0 if its stamp is gone */

static uint
fd_yucacl_residence_us( fd_yucacl_session_t const * sess,
                        fd_yucacl_result_t const *  res,
                        long                        now ) {
  fd_yucacl_residence_t const * r = &sess->residence[ res->seq_id & (FD_YUCACL_RESIDENCE_CNT-1UL) ];
  if( FD_UNLIKELY( r->rx_ns<=0L || r->seq_id!=res->seq_id || r->scheduler_gen!=res->scheduler_gen ) ) return 0U;
  return (uint)fd_ulong_min( fd_ulong_sat_sub( (ulong)fd_long_max( now, 0L ), (ulong)r->rx_ns )/1000UL, UINT_MAX );
}

/* fd_yucacl_result_kind returns res's FD_METRICS_ENUM_YUCACL_RESULT_V_*_IDX
   and, for a result not committed, sets *index and *reason to its
   NotCommitted reason: the deserialization error, else the scheduling
   error, else a member that failed sanitize, else the first transaction
   error not COMMIT_CANCELLED (POH_TIMEOUT if all members of a batch of
   several were cancelled), else GenericInvalid. */

static ulong
fd_yucacl_result_kind( fd_yucacl_result_t const * res,
                       uint *                     index,
                       uint *                     reason ) {
  *index  = 0U;
  *reason = 0U;
  if( FD_LIKELY( res->execution_success ) ) return FD_METRICS_ENUM_YUCACL_RESULT_V_COMMITTED_IDX;
  if( res->batch_err==FD_YUCACL_BATCH_ERR_DESER ) {
    *index  = res->deser_index;
    *reason = res->deser_reason;
    return FD_METRICS_ENUM_YUCACL_RESULT_V_DESERIALIZATION_IDX;
  }
  if( res->scheduling_error!=FD_YUCACL_SCHED_ERR_NONE ) {
    *reason = res->scheduling_error;
    return FD_METRICS_ENUM_YUCACL_RESULT_V_SCHEDULING_ERROR_IDX;
  }
  for( ulong i=0UL; i<res->txn_cnt; i++ ) {
    if( FD_UNLIKELY( !res->sanitize_success[ i ] ) ) {
      *index  = (uint)i;
      *reason = yuca_types_DeserializationErrorReason_SANITIZE_ERROR;
      return FD_METRICS_ENUM_YUCACL_RESULT_V_DESERIALIZATION_IDX;
    }
  }
  if( res->transaction_err_cnt ) {
    for( ulong i=0UL; i<res->txn_cnt; i++ ) {
      if( FD_LIKELY( res->transaction_err[ i ]==yuca_types_TransactionErrorReason_COMMIT_CANCELLED ) ) continue;
      *index  = (uint)i;
      *reason = res->transaction_err[ i ];
      return FD_METRICS_ENUM_YUCACL_RESULT_V_TRANSACTION_ERROR_IDX;
    }
    if( res->txn_cnt>1U ) {
      *reason = yuca_types_SchedulingError_POH_TIMEOUT;
      return FD_METRICS_ENUM_YUCACL_RESULT_V_SCHEDULING_ERROR_IDX;
    }
    *reason = res->transaction_err[ 0 ];
    return FD_METRICS_ENUM_YUCACL_RESULT_V_TRANSACTION_ERROR_IDX;
  }
  return FD_METRICS_ENUM_YUCACL_RESULT_V_GENERIC_IDX;
}

/* The results message is written in one pass, every length known
   before the bytes it prefixes, laid out as nanopb lays it out: fields
   in field number order, a proto3 scalar omitted when 0, a oneof member
   always written (test_yucacl_results checks it byte for byte). */

static char const fd_yucacl_generic_msg[] = "batch execution failed";
#define FD_YUCACL_GENERIC_MSG_SZ (sizeof(fd_yucacl_generic_msg)-1UL)

static inline ulong
fd_yucacl_varint_sz( ulong v ) {
  return 1UL + (ulong)fd_ulong_find_msb( v|1UL )/7UL;
}

static inline uchar *
fd_yucacl_varint( uchar * p,
                  ulong   v ) {
  while( v>=0x80UL ) { *p++ = (uchar)( v|0x80UL ); v >>= 7; }
  *p++ = (uchar)v;
  return p;
}

/* A scalar field, omitted when 0 */

static inline ulong
fd_yucacl_pb_uint_sz( uint  field,
                      ulong v ) {
  return v ? fd_yucacl_varint_sz( fd_pb_tag( FD_PB_WIRE_TYPE_VARINT, field ) )+fd_yucacl_varint_sz( v ) : 0UL;
}

static inline uchar *
fd_yucacl_pb_uint( uchar * p,
                   uint    field,
                   ulong   v ) {
  if( v ) p = fd_yucacl_varint( fd_yucacl_varint( p, fd_pb_tag( FD_PB_WIRE_TYPE_VARINT, field ) ), v );
  return p;
}

/* A length-delimited field of sz bytes: its tag and length, the caller
   writes the sz bytes */

static inline ulong
fd_yucacl_pb_len_sz( uint  field,
                     ulong sz ) {
  return fd_yucacl_varint_sz( fd_pb_tag( FD_PB_WIRE_TYPE_LEN, field ) )+fd_yucacl_varint_sz( sz )+sz;
}

static inline uchar *
fd_yucacl_pb_len( uchar * p,
                  uint    field,
                  ulong   sz ) {
  return fd_yucacl_varint( fd_yucacl_varint( p, fd_pb_tag( FD_PB_WIRE_TYPE_LEN, field ) ), sz );
}

static inline ulong
fd_yucacl_txn_success( fd_yucacl_result_t const * res,
                       ulong                      i ) {
  return res->sanitize_success[ i ] && !res->transaction_err[ i ];
}

/* fd_yucacl_txn_committed_sz: the TransactionCommittedResult of member i */

static inline ulong
fd_yucacl_txn_committed_sz( fd_yucacl_result_t const * res,
                            ulong                      i ) {
  return fd_yucacl_pb_uint_sz( yuca_types_TransactionCommittedResult_cus_consumed_tag,                 res->consumed_cus[ i ]              ) +
         fd_yucacl_pb_uint_sz( yuca_types_TransactionCommittedResult_feepayer_balance_lamports_tag, res->feepayer_balance[ i ]             ) +
         fd_yucacl_pb_uint_sz( yuca_types_TransactionCommittedResult_loaded_accounts_data_size_tag, res->loaded_accounts_data_size[ i ] ) +
         fd_yucacl_pb_uint_sz( yuca_types_TransactionCommittedResult_execution_success_tag,            fd_yucacl_txn_success( res, i )     );
}

/* fd_yucacl_generic_sz: the GenericInvalid */

static inline ulong
fd_yucacl_generic_sz( void ) {
  return fd_yucacl_pb_len_sz( yuca_types_GenericInvalid_message_tag, FD_YUCACL_GENERIC_MSG_SZ );
}

/* fd_yucacl_result_wire_t: what one AtomicTxnBatchResult encodes,
   fixed before it is written */

struct fd_yucacl_result_wire {
  uint  residence_us;
  uint  kind;     /* fd_yucacl_result_kind */
  uint  index;
  uint  reason;
  ulong body_sz;  /* the Committed or NotCommitted */
  ulong sz;       /* the AtomicTxnBatchResult */
};

typedef struct fd_yucacl_result_wire fd_yucacl_result_wire_t;

/* fd_yucacl_reason_sz: the TransactionError or DeserializationError */

static inline ulong
fd_yucacl_reason_sz( fd_yucacl_result_wire_t const * w ) {
  return fd_yucacl_pb_uint_sz( yuca_types_TransactionError_index_tag,     w->index  ) +
         fd_yucacl_pb_uint_sz( yuca_types_TransactionError_reason_tag, w->reason );
}

FD_STATIC_ASSERT( yuca_types_TransactionError_index_tag ==yuca_types_DeserializationError_index_tag &&
                  yuca_types_TransactionError_reason_tag==yuca_types_DeserializationError_reason_tag, yucacl_reason_layout );

ulong
fd_yucacl_results_encode( fd_yucacl_session_t const * sess,
                          ulong                       cnt,
                          long                        now,
                          uchar *                     buf,
                          ulong                       buf_sz ) {
  FD_TEST( cnt<=FD_YUCACL_RESULTS_PER_MSG );
  fd_yucacl_result_wire_t wire[ FD_YUCACL_RESULTS_PER_MSG ];

  ulong multi_sz = 0UL;
  for( ulong i=0UL; i<cnt; i++ ) {
    fd_yucacl_result_t const * res = &sess->result[ (sess->result_head+i) % FD_YUCACL_RESULT_MAX ];
    fd_yucacl_result_wire_t *  w   = &wire[ i ];
    w->residence_us = fd_yucacl_residence_us( sess, res, now );
    w->kind         = (uint)fd_yucacl_result_kind( res, &w->index, &w->reason );
    ulong body_sz = 0UL;
    switch( w->kind ) {
    case FD_METRICS_ENUM_YUCACL_RESULT_V_COMMITTED_IDX:
      for( ulong j=0UL; j<res->txn_cnt; j++ ) {
        body_sz += fd_yucacl_pb_len_sz( yuca_types_Committed_transaction_results_tag, fd_yucacl_txn_committed_sz( res, j ) );
      }
      break;
    case FD_METRICS_ENUM_YUCACL_RESULT_V_TRANSACTION_ERROR_IDX:
      body_sz = fd_yucacl_pb_len_sz( yuca_types_NotCommitted_transaction_error_tag, fd_yucacl_reason_sz( w ) );
      break;
    case FD_METRICS_ENUM_YUCACL_RESULT_V_DESERIALIZATION_IDX:
      body_sz = fd_yucacl_pb_len_sz( yuca_types_NotCommitted_deserialization_error_tag, fd_yucacl_reason_sz( w ) );
      break;
    case FD_METRICS_ENUM_YUCACL_RESULT_V_SCHEDULING_ERROR_IDX:
      body_sz = fd_yucacl_varint_sz( fd_pb_tag( FD_PB_WIRE_TYPE_VARINT, yuca_types_NotCommitted_scheduling_error_tag ) )+fd_yucacl_varint_sz( w->reason );
      break;
    default: /* GENERIC */
      body_sz = fd_yucacl_pb_len_sz( yuca_types_NotCommitted_generic_invalid_tag, fd_yucacl_generic_sz() );
      break;
    }
    w->body_sz = body_sz;
    w->sz      = fd_yucacl_pb_uint_sz( yuca_types_AtomicTxnBatchResult_seq_id_tag, res->seq_id ) +
                 fd_yucacl_pb_len_sz ( w->kind==FD_METRICS_ENUM_YUCACL_RESULT_V_COMMITTED_IDX ? yuca_types_AtomicTxnBatchResult_committed_tag :
                                                                                               yuca_types_AtomicTxnBatchResult_not_committed_tag, body_sz ) +
                 fd_yucacl_pb_uint_sz( yuca_types_AtomicTxnBatchResult_leader_residence_us_tag, w->residence_us ) +
                 fd_yucacl_pb_uint_sz( yuca_types_AtomicTxnBatchResult_leader_queue_us_tag,     res->queue_us   ) +
                 fd_yucacl_pb_uint_sz( yuca_types_AtomicTxnBatchResult_leader_not_ready_us_tag, res->not_ready_us ) +
                 fd_yucacl_pb_uint_sz( yuca_types_AtomicTxnBatchResult_leader_head_us_tag,      res->head_us      );
    multi_sz += fd_yucacl_pb_len_sz( yuca_types_MultipleAtomicTxnBatchResult_results_tag, w->sz );
  }
  ulong v0_sz = fd_yucacl_pb_len_sz( yuca_api_SchedulerMessageV0_multiple_atomic_txn_batch_result_tag, multi_sz );
  ulong sz    = fd_yucacl_pb_len_sz( yuca_api_SchedulerMessage_v0_tag, v0_sz );
  if( FD_UNLIKELY( sz>buf_sz ) ) return 0UL;

  uchar * p = fd_yucacl_pb_len( buf, yuca_api_SchedulerMessage_v0_tag, v0_sz );
  p = fd_yucacl_pb_len( p, yuca_api_SchedulerMessageV0_multiple_atomic_txn_batch_result_tag, multi_sz );
  for( ulong i=0UL; i<cnt; i++ ) {
    fd_yucacl_result_t const *      res = &sess->result[ (sess->result_head+i) % FD_YUCACL_RESULT_MAX ];
    fd_yucacl_result_wire_t const * w   = &wire[ i ];
    p = fd_yucacl_pb_len ( p, yuca_types_MultipleAtomicTxnBatchResult_results_tag, w->sz );
    p = fd_yucacl_pb_uint( p, yuca_types_AtomicTxnBatchResult_seq_id_tag, res->seq_id );
    switch( w->kind ) {
    case FD_METRICS_ENUM_YUCACL_RESULT_V_COMMITTED_IDX:
      p = fd_yucacl_pb_len( p, yuca_types_AtomicTxnBatchResult_committed_tag, w->body_sz );
      for( ulong j=0UL; j<res->txn_cnt; j++ ) {
        p = fd_yucacl_pb_len ( p, yuca_types_Committed_transaction_results_tag, fd_yucacl_txn_committed_sz( res, j ) );
        p = fd_yucacl_pb_uint( p, yuca_types_TransactionCommittedResult_cus_consumed_tag,                 res->consumed_cus[ j ]              );
        p = fd_yucacl_pb_uint( p, yuca_types_TransactionCommittedResult_feepayer_balance_lamports_tag, res->feepayer_balance[ j ]             );
        p = fd_yucacl_pb_uint( p, yuca_types_TransactionCommittedResult_loaded_accounts_data_size_tag, res->loaded_accounts_data_size[ j ] );
        p = fd_yucacl_pb_uint( p, yuca_types_TransactionCommittedResult_execution_success_tag,            fd_yucacl_txn_success( res, j )     );
      }
      break;
    case FD_METRICS_ENUM_YUCACL_RESULT_V_TRANSACTION_ERROR_IDX:
    case FD_METRICS_ENUM_YUCACL_RESULT_V_DESERIALIZATION_IDX:
      p = fd_yucacl_pb_len ( p, yuca_types_AtomicTxnBatchResult_not_committed_tag, w->body_sz );
      p = fd_yucacl_pb_len ( p, w->kind==FD_METRICS_ENUM_YUCACL_RESULT_V_TRANSACTION_ERROR_IDX ? yuca_types_NotCommitted_transaction_error_tag :
                                                                                               yuca_types_NotCommitted_deserialization_error_tag, fd_yucacl_reason_sz( w ) );
      p = fd_yucacl_pb_uint( p, yuca_types_TransactionError_index_tag,     w->index  );
      p = fd_yucacl_pb_uint( p, yuca_types_TransactionError_reason_tag, w->reason );
      break;
    case FD_METRICS_ENUM_YUCACL_RESULT_V_SCHEDULING_ERROR_IDX:
      p = fd_yucacl_pb_len( p, yuca_types_AtomicTxnBatchResult_not_committed_tag, w->body_sz );
      p = fd_yucacl_varint( p, fd_pb_tag( FD_PB_WIRE_TYPE_VARINT, yuca_types_NotCommitted_scheduling_error_tag ) );
      p = fd_yucacl_varint( p, w->reason );
      break;
    default: /* GENERIC */
      p = fd_yucacl_pb_len( p, yuca_types_AtomicTxnBatchResult_not_committed_tag, w->body_sz );
      p = fd_yucacl_pb_len( p, yuca_types_NotCommitted_generic_invalid_tag, fd_yucacl_generic_sz() );
      p = fd_yucacl_pb_len( p, yuca_types_GenericInvalid_message_tag, FD_YUCACL_GENERIC_MSG_SZ );
      fd_memcpy( p, fd_yucacl_generic_msg, FD_YUCACL_GENERIC_MSG_SZ );
      p += FD_YUCACL_GENERIC_MSG_SZ;
      break;
    }
    p = fd_yucacl_pb_uint( p, yuca_types_AtomicTxnBatchResult_leader_residence_us_tag, w->residence_us );
    p = fd_yucacl_pb_uint( p, yuca_types_AtomicTxnBatchResult_leader_queue_us_tag,     res->queue_us   );
    p = fd_yucacl_pb_uint( p, yuca_types_AtomicTxnBatchResult_leader_not_ready_us_tag, res->not_ready_us );
    p = fd_yucacl_pb_uint( p, yuca_types_AtomicTxnBatchResult_leader_head_us_tag,      res->head_us      );
  }
  return sz;
}

int
fd_yucacl_results_send( fd_yucacl_session_t * sess,
                        long                  now ) {
  fd_yucacl_tile_t * ctx = sess->tile;
  if( FD_LIKELY( !sess->result_cnt || !sess->stream || !sess->live ) ) return 0;

  ulong cnt = fd_ulong_min( sess->result_cnt, FD_YUCACL_RESULTS_PER_MSG );
  ulong sz  = fd_yucacl_results_encode( sess, cnt, now, ctx->result_pb, sizeof(ctx->result_pb) );
  if( FD_UNLIKELY( !sz ) ) FD_LOG_CRIT(( "yucacl: results do not encode" )); /* bounded by FD_YUCACL_RESULT_MSG_MAX */

  /* Written whole or not at all: the stream's next message must not
     wait behind half of this one */
  if( FD_UNLIKELY( fd_grpc_client_stream_send_fits( sess->grpc_client, sess->stream, sz, 0UL )!=1 ||
                   !fd_grpc_client_stream_send_msg1( sess->grpc_client, sess->stream, ctx->result_pb, sz ) ) ) {
    ctx->metrics.result_msg[ FD_METRICS_ENUM_YUCACL_OUTCOME_V_FAIL_IDX ]++;
    return 0;
  }
  ctx->metrics.result_msg[ FD_METRICS_ENUM_YUCACL_OUTCOME_V_OK_IDX ]++;
  for( ulong i=0UL; i<cnt; i++ ) {
    ulong                      j   = (sess->result_head+i) % FD_YUCACL_RESULT_MAX;
    fd_yucacl_result_t const * res = &sess->result[ j ];
    uint index, reason;
    ctx->metrics.result_sent[ fd_yucacl_result_kind( res, &index, &reason ) ]++;
    fd_histf_sample( ctx->metrics.result_queue_delay, (ulong)fd_long_max( now-sess->result_read_ns[ j ], 0L ) );
  }
  sess->result_head = (sess->result_head+cnt) % FD_YUCACL_RESULT_MAX;
  sess->result_cnt -= cnt;
  return 1;
}
