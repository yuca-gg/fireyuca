/* test_yucacl_results: fd_yucacl_results_encode, the results message
   written by hand, against the nanopb encoder it replaced, kept below
   as it was as the reference: the same bytes for every result kind
   (committed of 0 to 5 members, deserialization, scheduling, sanitize,
   transaction and generic errors, and random field soup), 0, 1, 64 and
   random counts across the queue's wrap, every field at its varint
   boundaries and at its maximum, residences live, stale and saturated,
   queue times of 0 (omitted) to USHORT_MAX.
   A message one byte over the buffer encodes to nothing in both, and
   the hand-written encoder writes no byte of it. */

#include "fd_yucacl_private.h"
#include "../../third_party/nanopb/pb_encode.h"

static fd_yucacl_session_t sess[1];

/* The reference: fd_yucacl_results.c before the hand-written encoder,
   renamed ************************************************************/

/* ref_residence_us is the microseconds from the arrival of res's
   batch to now, saturated, 0 if its stamp is gone */

static uint
ref_residence_us( fd_yucacl_session_t const * sess,
                        fd_yucacl_result_t const *  res,
                        long                        now ) {
  fd_yucacl_residence_t const * r = &sess->residence[ res->seq_id & (FD_YUCACL_RESIDENCE_CNT-1UL) ];
  if( FD_UNLIKELY( r->rx_ns<=0L || r->seq_id!=res->seq_id || r->scheduler_gen!=res->scheduler_gen ) ) return 0U;
  return (uint)fd_ulong_min( fd_ulong_sat_sub( (ulong)fd_long_max( now, 0L ), (ulong)r->rx_ns )/1000UL, UINT_MAX );
}

/* ref_result_kind fills out, the NotCommitted of res, and returns
   its FD_METRICS_ENUM_YUCACL_RESULT_V_*_IDX: the deserialization error,
   else the scheduling error, else a member that failed sanitize, else
   the first transaction error not COMMIT_CANCELLED (POH_TIMEOUT if all
   members of a batch of several were cancelled), else GenericInvalid. */

static ulong
ref_result_kind( fd_yucacl_result_t const *  res,
                       yuca_types_NotCommitted * out ) {
  if( res->batch_err==FD_YUCACL_BATCH_ERR_DESER ) {
    out->which_reason                        = yuca_types_NotCommitted_deserialization_error_tag;
    out->reason.deserialization_error.index  = res->deser_index;
    out->reason.deserialization_error.reason = (yuca_types_DeserializationErrorReason)res->deser_reason;
    return FD_METRICS_ENUM_YUCACL_RESULT_V_DESERIALIZATION_IDX;
  }
  if( res->scheduling_error!=FD_YUCACL_SCHED_ERR_NONE ) {
    out->which_reason            = yuca_types_NotCommitted_scheduling_error_tag;
    out->reason.scheduling_error = (yuca_types_SchedulingError)res->scheduling_error;
    return FD_METRICS_ENUM_YUCACL_RESULT_V_SCHEDULING_ERROR_IDX;
  }
  for( ulong i=0UL; i<res->txn_cnt; i++ ) {
    if( FD_UNLIKELY( !res->sanitize_success[ i ] ) ) {
      out->which_reason                        = yuca_types_NotCommitted_deserialization_error_tag;
      out->reason.deserialization_error.index  = (uint)i;
      out->reason.deserialization_error.reason = yuca_types_DeserializationErrorReason_SANITIZE_ERROR;
      return FD_METRICS_ENUM_YUCACL_RESULT_V_DESERIALIZATION_IDX;
    }
  }
  if( res->transaction_err_cnt ) {
    for( ulong i=0UL; i<res->txn_cnt; i++ ) {
      if( FD_LIKELY( res->transaction_err[ i ]==yuca_types_TransactionErrorReason_COMMIT_CANCELLED ) ) continue;
      out->which_reason                    = yuca_types_NotCommitted_transaction_error_tag;
      out->reason.transaction_error.index  = (uint)i;
      out->reason.transaction_error.reason = (yuca_types_TransactionErrorReason)res->transaction_err[ i ];
      return FD_METRICS_ENUM_YUCACL_RESULT_V_TRANSACTION_ERROR_IDX;
    }
    if( res->txn_cnt>1U ) {
      out->which_reason            = yuca_types_NotCommitted_scheduling_error_tag;
      out->reason.scheduling_error = yuca_types_SchedulingError_POH_TIMEOUT;
      return FD_METRICS_ENUM_YUCACL_RESULT_V_SCHEDULING_ERROR_IDX;
    }
    out->which_reason                    = yuca_types_NotCommitted_transaction_error_tag;
    out->reason.transaction_error.index  = 0U;
    out->reason.transaction_error.reason = (yuca_types_TransactionErrorReason)res->transaction_err[ 0 ];
    return FD_METRICS_ENUM_YUCACL_RESULT_V_TRANSACTION_ERROR_IDX;
  }
  out->which_reason = yuca_types_NotCommitted_generic_invalid_tag;
  fd_cstr_ncpy( out->reason.generic_invalid.message, "batch execution failed", sizeof(out->reason.generic_invalid.message) );
  return FD_METRICS_ENUM_YUCACL_RESULT_V_GENERIC_IDX;
}

static bool
ref_encode_committed( pb_ostream_t *     stream,
                            pb_field_t const * field,
                            void * const *     arg ) {
  fd_yucacl_result_t const * res = *arg;
  for( ulong i=0UL; i<res->txn_cnt; i++ ) {
    yuca_types_TransactionCommittedResult r = yuca_types_TransactionCommittedResult_init_zero;
    r.cus_consumed              = res->consumed_cus[ i ];
    r.feepayer_balance_lamports = res->feepayer_balance[ i ];
    r.loaded_accounts_data_size = res->loaded_accounts_data_size[ i ];
    r.execution_success         = res->sanitize_success[ i ] && !res->transaction_err[ i ];
    if( FD_UNLIKELY( !pb_encode_tag_for_field( stream, field ) ||
                     !pb_encode_submessage( stream, yuca_types_TransactionCommittedResult_fields, &r ) ) ) return false;
  }
  return true;
}

/* The results message under construction: nanopb sizes a submessage
   before it writes it, so both passes see the same time */

struct ref_arg {
  fd_yucacl_session_t * sess;
  ulong                 cnt;
  long                  now;
};

typedef struct ref_arg ref_arg_t;

static bool
ref_encode_results( pb_ostream_t *     stream,
                          pb_field_t const * field,
                          void * const *     arg ) {
  ref_arg_t const * a    = *arg;
  fd_yucacl_session_t const *     sess = a->sess;
  for( ulong i=0UL; i<a->cnt; i++ ) {
    fd_yucacl_result_t const * res = &sess->result[ (sess->result_head+i) % FD_YUCACL_RESULT_MAX ];
    yuca_types_AtomicTxnBatchResult r = yuca_types_AtomicTxnBatchResult_init_zero;
    r.seq_id              = res->seq_id;
    r.leader_residence_us = ref_residence_us( sess, res, a->now );
    r.leader_queue_us     = res->queue_us;
    r.leader_not_ready_us = res->not_ready_us;
    r.leader_head_us      = res->head_us;
    if( FD_LIKELY( res->execution_success ) ) {
      r.which_result = yuca_types_AtomicTxnBatchResult_committed_tag;
      r.result.committed.transaction_results.funcs.encode = ref_encode_committed;
      r.result.committed.transaction_results.arg          = (void *)res;
    } else {
      r.which_result = yuca_types_AtomicTxnBatchResult_not_committed_tag;
      ref_result_kind( res, &r.result.not_committed );
    }
    if( FD_UNLIKELY( !pb_encode_tag_for_field( stream, field ) ||
                     !pb_encode_submessage( stream, yuca_types_AtomicTxnBatchResult_fields, &r ) ) ) return false;
  }
  return true;
}


static ulong
ref_encode( ulong   cnt,
            long    now,
            uchar * buf,
            ulong   buf_sz ) {
  ref_arg_t a = { .sess = sess, .cnt = cnt, .now = now };
  yuca_api_SchedulerMessage msg = yuca_api_SchedulerMessage_init_zero;
  msg.which_versioned_msg        = yuca_api_SchedulerMessage_v0_tag;
  msg.versioned_msg.v0.which_msg = yuca_api_SchedulerMessageV0_multiple_atomic_txn_batch_result_tag;
  msg.versioned_msg.v0.msg.multiple_atomic_txn_batch_result.results.funcs.encode = ref_encode_results;
  msg.versioned_msg.v0.msg.multiple_atomic_txn_batch_result.results.arg          = &a;
  pb_ostream_t os = pb_ostream_from_buffer( buf, buf_sz );
  return pb_encode( &os, &yuca_api_SchedulerMessage_msg, &msg ) ? os.bytes_written : 0UL;
}

/* The generator *******************************************************/

static ulong const edge[] = {
  0UL, 1UL, 127UL, 128UL, 255UL, 256UL, 16383UL, 16384UL, 65534UL, 65535UL, 65536UL,
  (1UL<<21)-1UL, 1UL<<21, (1UL<<28)-1UL, 1UL<<28, (ulong)UINT_MAX, 1UL<<32,
  (1UL<<35)-1UL, 1UL<<35, (1UL<<42)-1UL, 1UL<<42, (1UL<<49)-1UL, 1UL<<49,
  (1UL<<56)-1UL, 1UL<<56, (1UL<<63)-1UL, 1UL<<63, ULONG_MAX
};

/* val: a value in [0,max], max one less than a power of two, often 0,
   often a varint boundary, else of random width */

static ulong
val( fd_rng_t * rng,
     ulong      max ) {
  switch( fd_rng_uint_roll( rng, 4U ) ) {
  case 0U:  return 0UL;
  case 1U:  return edge[ fd_rng_uint_roll( rng, (uint)(sizeof(edge)/sizeof(edge[0])) ) ] & max;
  default:  return ( fd_rng_ulong( rng ) >> fd_rng_uint_roll( rng, 64U ) ) & max;
  }
}

static fd_yucacl_result_t
gen_result( fd_rng_t * rng ) {
  uint  seq_id  = (uint)val( rng, UINT_MAX );
  uchar txn_cnt = (uchar)fd_rng_uint_roll( rng, (uint)FD_YUCACL_TXN_MAX+1U );
  fd_yucacl_result_t res = fd_yucacl_result_base( seq_id, sess->scheduler_gen, 0UL, txn_cnt );
  for( ulong i=0UL; i<txn_cnt; i++ ) {
    res.consumed_cus             [ i ] = (uint)val( rng, UINT_MAX  );
    res.feepayer_balance         [ i ] =       val( rng, ULONG_MAX );
    res.loaded_accounts_data_size[ i ] = (uint)val( rng, UINT_MAX  );
    res.sanitize_success         [ i ] = 1U;
  }
  switch( fd_rng_uint_roll( rng, 7U ) ) {
  case 0U: /* committed, a member at times failed (execution_success false) */
    res.execution_success = 1U;
    for( ulong i=0UL; i<txn_cnt; i++ ) {
      if( !fd_rng_uint_roll( rng, 4U ) ) res.transaction_err [ i ] = (uchar)val( rng, UCHAR_MAX );
      if( !fd_rng_uint_roll( rng, 8U ) ) res.sanitize_success[ i ] = 0U;
    }
    break;
  case 1U:
    res = fd_yucacl_result_deser_err( seq_id, sess->scheduler_gen, 0UL, txn_cnt, (uchar)val( rng, UCHAR_MAX ), (uchar)val( rng, UCHAR_MAX ) );
    break;
  case 2U:
    res = fd_yucacl_result_sched_err( seq_id, sess->scheduler_gen, 0UL, txn_cnt, (ushort)fd_ulong_min( val( rng, USHORT_MAX ), USHORT_MAX-1UL ) );
    break;
  case 3U: /* a member failed sanitize */
    if( txn_cnt ) res.sanitize_success[ fd_rng_uint_roll( rng, (uint)txn_cnt ) ] = 0U;
    break;
  case 4U: /* a member failed, the others cancelled; or all cancelled */
    if( txn_cnt ) {
      yuca_types_TransactionErrorReason reason = fd_rng_uint_roll( rng, 3U ) ? (yuca_types_TransactionErrorReason)val( rng, UCHAR_MAX ) :
                                                                               yuca_types_TransactionErrorReason_COMMIT_CANCELLED;
      fd_yucacl_result_mark_not_committed_txn_error( &res, fd_rng_uint_roll( rng, (uint)txn_cnt ), reason );
    }
    break;
  case 5U: /* generic */
    break;
  default: /* random soup, member arrays in range */
    res.execution_success   = (uchar)fd_rng_uint_roll( rng, 2U );
    res.scheduling_error    = fd_rng_uint_roll( rng, 2U ) ? FD_YUCACL_SCHED_ERR_NONE : (ushort)val( rng, USHORT_MAX );
    res.batch_err           = (uchar)fd_rng_uint_roll( rng, 3U );
    res.deser_index         = fd_rng_uchar( rng );
    res.deser_reason        = fd_rng_uchar( rng );
    res.transaction_err_cnt = (uchar)fd_rng_uint_roll( rng, 3U );
    for( ulong i=0UL; i<txn_cnt; i++ ) {
      res.transaction_err [ i ] = (uchar)val( rng, UCHAR_MAX );
      res.sanitize_success[ i ] = (uchar)( fd_rng_uint_roll( rng, 4U )!=0U );
    }
    break;
  }
  res.queue_us     = (ushort)val( rng, USHORT_MAX );
  res.not_ready_us = (ushort)val( rng, USHORT_MAX );
  res.head_us      = (ushort)val( rng, USHORT_MAX );
  return res;
}

/* stamp the residence of res: live, a later seq_id's, another
   session's, never stamped, or after now */

static void
gen_residence( fd_rng_t *                 rng,
               fd_yucacl_result_t const * res,
               long                       now ) {
  fd_yucacl_residence_t * r = &sess->residence[ res->seq_id & (FD_YUCACL_RESIDENCE_CNT-1UL) ];
  r->seq_id        = res->seq_id;
  r->scheduler_gen = res->scheduler_gen;
  r->rx_ns         = (long)val( rng, (ulong)LONG_MAX );
  switch( fd_rng_uint_roll( rng, 6U ) ) {
  case 0U: r->seq_id += (uint)FD_YUCACL_RESIDENCE_CNT;  break;
  case 1U: r->scheduler_gen++;                    break;
  case 2U: r->rx_ns = -(long)val( rng, (ulong)LONG_MAX ); break;
  case 3U: r->rx_ns = now-(long)val( rng, (1UL<<45)-1UL ); break;
  default:                                        break;
  }
}

/* The checks **********************************************************/

static uchar ref_buf[ FD_YUCACL_RESULT_MSG_MAX ];
static uchar new_buf[ FD_YUCACL_RESULT_MSG_MAX+64UL ];

/* check encodes the first cnt results queued on sess with both, and
   returns the message's size */

static ulong
check( ulong cnt,
       long  now ) {
  ulong ref_sz = ref_encode( cnt, now, ref_buf, sizeof(ref_buf) );
  FD_TEST( ref_sz );

  memset( new_buf, 0xa5, sizeof(new_buf) );
  ulong sz = fd_yucacl_results_encode( sess, cnt, now, new_buf, FD_YUCACL_RESULT_MSG_MAX );
  if( FD_UNLIKELY( sz!=ref_sz || memcmp( new_buf, ref_buf, sz ) ) ) {
    FD_LOG_HEXDUMP_WARNING(( "nanopb",  ref_buf, ref_sz ));
    FD_LOG_HEXDUMP_WARNING(( "by hand", new_buf, sz     ));
    FD_LOG_ERR(( "FAIL: %lu results encode to %lu bytes by hand, %lu by nanopb", cnt, sz, ref_sz ));
  }
  for( ulong i=sz; i<sizeof(new_buf); i++ ) FD_TEST( new_buf[ i ]==0xa5 );

  /* Exactly the buffer, and a byte short */
  memset( new_buf, 0xa5, sizeof(new_buf) );
  FD_TEST( fd_yucacl_results_encode( sess, cnt, now, new_buf, sz )==sz && !memcmp( new_buf, ref_buf, sz ) );
  memset( new_buf, 0xa5, sizeof(new_buf) );
  FD_TEST( !fd_yucacl_results_encode( sess, cnt, now, new_buf, sz-1UL ) );
  for( ulong i=0UL; i<sizeof(new_buf); i++ ) FD_TEST( new_buf[ i ]==0xa5 );
  FD_TEST( !ref_encode( cnt, now, ref_buf, sz-1UL ) );
  return sz;
}

/* queue cnt results at head */

static void
queue( fd_rng_t * rng,
       ulong      head,
       ulong      cnt,
       long       now ) {
  sess->result_head = head;
  sess->result_cnt  = cnt;
  for( ulong i=0UL; i<cnt; i++ ) {
    fd_yucacl_result_t * res = &sess->result[ (head+i) % FD_YUCACL_RESULT_MAX ];
    *res = gen_result( rng );
    gen_residence( rng, res, now );
  }
}

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );
  ulong iter = fd_env_strip_cmdline_ulong( &argc, &argv, "--iter", NULL, 20000UL );
  fd_rng_t _rng[1]; fd_rng_t * rng = fd_rng_join( fd_rng_new( _rng, 1234U, 0UL ) );
  sess->scheduler_gen = 7;

  /* None, one, and a full message, at the queue's wrap */
  ulong const cnts[] = { 0UL, 1UL, FD_YUCACL_RESULTS_PER_MSG };
  for( ulong c=0UL; c<sizeof(cnts)/sizeof(cnts[0]); c++ ) {
    for( ulong r=0UL; r<200UL; r++ ) {
      long now = (long)val( rng, (ulong)LONG_MAX );
      queue( rng, FD_YUCACL_RESULT_MAX-1UL-fd_rng_uint_roll( rng, 8U ), cnts[ c ], now );
      check( cnts[ c ], now );
    }
  }

  /* Every field at its maximum: the largest message, within the bound */
  long now = LONG_MAX;
  sess->result_head = 0UL;
  for( ulong i=0UL; i<FD_YUCACL_RESULTS_PER_MSG; i++ ) {
    fd_yucacl_result_t * res = &sess->result[ i ];
    *res = fd_yucacl_result_base( UINT_MAX-(uint)i, sess->scheduler_gen, ULONG_MAX, FD_YUCACL_TXN_MAX );
    res->execution_success = 1U;
    for( ulong j=0UL; j<FD_YUCACL_TXN_MAX; j++ ) {
      res->consumed_cus[ j ] = UINT_MAX; res->feepayer_balance[ j ] = ULONG_MAX; res->loaded_accounts_data_size[ j ] = UINT_MAX;
      res->sanitize_success[ j ] = 1U;
    }
    res->queue_us = res->not_ready_us = res->head_us = USHORT_MAX;
    sess->residence[ res->seq_id & (FD_YUCACL_RESIDENCE_CNT-1UL) ] = (fd_yucacl_residence_t){ .seq_id = res->seq_id, .scheduler_gen = sess->scheduler_gen, .rx_ns = 1L };
  }
  ulong max_sz = check( FD_YUCACL_RESULTS_PER_MSG, now );
  FD_TEST( max_sz<=FD_YUCACL_RESULT_MSG_MAX );
  FD_LOG_NOTICE(( "64 committed x%lu at every maximum: %lu bytes (bound %lu)", FD_YUCACL_TXN_MAX, max_sz, FD_YUCACL_RESULT_MSG_MAX ));
  /* ... and the largest refusals */
  for( ulong i=0UL; i<FD_YUCACL_RESULTS_PER_MSG; i++ ) {
    fd_yucacl_result_t * res = &sess->result[ i ];
    *res = i&1UL ? fd_yucacl_result_sched_err( res->seq_id, sess->scheduler_gen, 0UL, FD_YUCACL_TXN_MAX, USHORT_MAX-1 ) :
                   fd_yucacl_result_base     ( res->seq_id, sess->scheduler_gen, 0UL, FD_YUCACL_TXN_MAX );
    fd_yucacl_result_mark_sanitize_success_all( res );
    res->queue_us = res->not_ready_us = res->head_us = USHORT_MAX;
  }
  FD_TEST( check( FD_YUCACL_RESULTS_PER_MSG, now )<=FD_YUCACL_RESULT_MSG_MAX );

  /* The queue time is field 5, last, and a 0 is not written */
  sess->result_head = 0UL;
  sess->result[ 0 ] = fd_yucacl_result_sched_err( 5U, sess->scheduler_gen, 0UL, 1U, 0 );
  sess->result[ 0 ].queue_us = 1234;
  ulong q_sz = check( 1UL, now );
  FD_TEST( ref_buf[ q_sz-3UL ]==0x28 && ref_buf[ q_sz-2UL ]==0xd2 && ref_buf[ q_sz-1UL ]==0x09 );
  sess->result[ 0 ].queue_us = 0;
  FD_TEST( check( 1UL, now )==q_sz-3UL );

  /* Its two parts at the head are fields 6 and 7, after it, and a 0 is
     not written */
  sess->result[ 0 ].queue_us     = 1234;
  sess->result[ 0 ].not_ready_us = 300;
  sess->result[ 0 ].head_us      = 5;
  ulong h_sz = check( 1UL, now );
  FD_TEST( h_sz==q_sz+5UL && ref_buf[ q_sz-3UL ]==0x28 );
  FD_TEST( ref_buf[ q_sz ]==0x30 && ref_buf[ q_sz+1UL ]==0xac && ref_buf[ q_sz+2UL ]==0x02 && ref_buf[ q_sz+3UL ]==0x38 && ref_buf[ q_sz+4UL ]==0x05 );
  sess->result[ 0 ].not_ready_us = 0;
  FD_TEST( check( 1UL, now )==q_sz+2UL );

  /* Random counts and heads */
  for( ulong r=0UL; r<iter; r++ ) {
    now = (long)val( rng, (ulong)LONG_MAX );
    if( !fd_rng_uint_roll( rng, 8U ) ) now = -now;
    ulong cnt = fd_rng_uint_roll( rng, (uint)FD_YUCACL_RESULTS_PER_MSG+1U );
    queue( rng, fd_rng_uint_roll( rng, (uint)FD_YUCACL_RESULT_MAX ), cnt, now );
    check( cnt, now );
  }

  fd_rng_delete( fd_rng_leave( rng ) );
  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
