#ifndef HEADER_fd_src_disco_yucacl_fd_yucacl_result_h
#define HEADER_fd_src_disco_yucacl_fd_yucacl_result_h

/* Building fd_yucacl_result_t (fd_yucacl.h) in the tiles that answer a
   builder's batch, carrying it on their links, and the execle to motor
   microblock that carries a committed batch's result until motor hands
   its entry to shred. */

#include "fd_yucacl.h"
#include "proto/yuca_types.pb.h"
#include "../fd_txn_m.h"
#include "../tiles.h"
#include "../stem/fd_stem.h"
#include "../../flamenco/runtime/fd_runtime_err.h"

FD_STATIC_ASSERT( FD_YUCACL_TXN_MAX==FD_PACK_MAX_TXN_PER_BUNDLE, yucacl_txn_max );
FD_STATIC_ASSERT( _yuca_types_TransactionErrorReason_MAX<=UCHAR_MAX, yucacl_txn_err_fits_uchar );

static inline fd_yucacl_result_t
fd_yucacl_result_base( uint   seq_id,
                       ushort scheduler_gen,
                       ulong  slot,
                       uchar  txn_cnt ) {
  return (fd_yucacl_result_t){
    .seq_id           = seq_id,
    .scheduler_gen    = scheduler_gen,
    .slot             = slot,
    .txn_cnt          = txn_cnt,
    .scheduling_error = FD_YUCACL_SCHED_ERR_NONE,
    .batch_err        = FD_YUCACL_BATCH_ERR_NONE
  };
}

/* fd_yucacl_result_sched_err: never scheduled, for a scheduling reason */

static inline fd_yucacl_result_t
fd_yucacl_result_sched_err( uint   seq_id,
                            ushort scheduler_gen,
                            ulong  slot,
                            uchar  txn_cnt,
                            ushort scheduling_error ) {
  fd_yucacl_result_t res = fd_yucacl_result_base( seq_id, scheduler_gen, slot, txn_cnt );
  res.scheduling_error = scheduling_error;
  return res;
}

/* fd_yucacl_result_deser_err: refused before execution, member idx for
   reason (a yuca_types_DeserializationErrorReason) */

static inline fd_yucacl_result_t
fd_yucacl_result_deser_err( uint   seq_id,
                            ushort scheduler_gen,
                            ulong  slot,
                            uchar  txn_cnt,
                            uchar  idx,
                            uchar  reason ) {
  fd_yucacl_result_t res = fd_yucacl_result_base( seq_id, scheduler_gen, slot, txn_cnt );
  res.batch_err    = FD_YUCACL_BATCH_ERR_DESER;
  res.deser_index  = idx;
  res.deser_reason = reason;
  return res;
}

static inline void
fd_yucacl_result_mark_sanitize_success( fd_yucacl_result_t * res,
                                        ulong                idx ) {
  if( FD_LIKELY( idx<FD_YUCACL_TXN_MAX ) ) res->sanitize_success[ idx ] = 1U;
}

static inline void
fd_yucacl_result_mark_sanitize_success_all( fd_yucacl_result_t * res ) {
  for( ulong i=0UL; i<res->txn_cnt; i++ ) fd_yucacl_result_mark_sanitize_success( res, i );
}

static inline void
fd_yucacl_result_set_txn_error( fd_yucacl_result_t *                 res,
                                ulong                                idx,
                                yuca_types_TransactionErrorReason reason ) {
  if( FD_LIKELY( idx<FD_YUCACL_TXN_MAX ) ) res->transaction_err[ idx ] = (uchar)reason;
}

static inline void
fd_yucacl_result_add_txn_error( fd_yucacl_result_t *                 res,
                                ulong                                idx,
                                yuca_types_TransactionErrorReason reason ) {
  if( FD_UNLIKELY( idx>=FD_YUCACL_TXN_MAX ) ) return;
  fd_yucacl_result_set_txn_error( res, idx, reason );
  res->transaction_err_cnt++;
}

/* fd_yucacl_result_mark_not_committed_txn_error: nothing committed
   because member idx failed for reason, the others cancelled */

static inline void
fd_yucacl_result_mark_not_committed_txn_error( fd_yucacl_result_t *                 res,
                                               ulong                                idx,
                                               yuca_types_TransactionErrorReason reason ) {
  res->execution_success = 0U;
  if( FD_LIKELY( res->transaction_err_cnt!=res->txn_cnt ) ) {
    for( ulong i=0UL; i<res->txn_cnt; i++ ) fd_yucacl_result_set_txn_error( res, i, yuca_types_TransactionErrorReason_COMMIT_CANCELLED );
    res->transaction_err_cnt = res->txn_cnt;
  }
  fd_yucacl_result_set_txn_error( res, idx, reason );
}

/* fd_yucacl_txn_err_from_pack_insert maps a pack insert refusal
   (FD_PACK_INSERT_REJECT_*) to the reason the builder gets, the
   nearest TransactionError.  PRIORITY and DUPLICATE are answered CONTAINER_FULL and
   INSTR_ACCT_CNT a SANITIZE deserialization error by the caller. */

static inline yuca_types_TransactionErrorReason
fd_yucacl_txn_err_from_pack_insert( int pack_rc ) {
  switch( pack_rc ) {
  case FD_PACK_INSERT_REJECT_UNAFFORDABLE:     return yuca_types_TransactionErrorReason_INSUFFICIENT_FUNDS_FOR_FEE;
  case FD_PACK_INSERT_REJECT_ADDR_LUT:         return yuca_types_TransactionErrorReason_ADDRESS_LOOKUP_TABLE_NOT_FOUND;
  case FD_PACK_INSERT_REJECT_EXPIRED:          return yuca_types_TransactionErrorReason_BLOCKHASH_NOT_FOUND;
  case FD_PACK_INSERT_REJECT_TOO_LARGE:        return yuca_types_TransactionErrorReason_WOULD_EXCEED_MAX_BLOCK_COST_LIMIT;
  case FD_PACK_INSERT_REJECT_ACCOUNT_CNT:      return yuca_types_TransactionErrorReason_TOO_MANY_ACCOUNT_LOCKS;
  case FD_PACK_INSERT_REJECT_DUPLICATE_ACCT:   return yuca_types_TransactionErrorReason_ACCOUNT_LOADED_TWICE;
  case FD_PACK_INSERT_REJECT_ESTIMATION_FAIL:  return yuca_types_TransactionErrorReason_SANITIZE_FAILURE;
  case FD_PACK_INSERT_REJECT_WRITES_SYSVAR:    return yuca_types_TransactionErrorReason_INVALID_WRITABLE_ACCOUNT;
  case FD_PACK_INSERT_REJECT_INVALID_NONCE:    return yuca_types_TransactionErrorReason_BLOCKHASH_NOT_FOUND;
  case FD_PACK_INSERT_REJECT_BUNDLE_BLACKLIST: return yuca_types_TransactionErrorReason_PROGRAM_EXECUTION_TEMPORARILY_RESTRICTED;
  case FD_PACK_INSERT_REJECT_ACCT_BLOCKLIST:   return yuca_types_TransactionErrorReason_SANITIZE_FAILURE;
  case FD_PACK_INSERT_REJECT_NONCE_CONFLICT:   return yuca_types_TransactionErrorReason_SANITIZE_FAILURE;
  default:                                     return yuca_types_TransactionErrorReason_COMMIT_CANCELLED;
  }
}

/* FD_RUNTIME_TXN_ERR_* codes in [-37,-2] are Agave TransactionError
   indices negated and minus one, and TransactionErrorReason uses the
   same indices.  The nonce codes refine BLOCKHASH_NOT_FOUND. */

FD_STATIC_ASSERT( -1-FD_RUNTIME_TXN_ERR_ACCOUNT_LOADED_TWICE==yuca_types_TransactionErrorReason_ACCOUNT_LOADED_TWICE &&
                  -1-FD_RUNTIME_TXN_ERR_UNBALANCED_TRANSACTION==yuca_types_TransactionErrorReason_UNBALANCED_TRANSACTION,
                  yucacl_txn_err_matches_runtime_err );

static inline yuca_types_TransactionErrorReason
fd_yucacl_txn_err_from_runtime_err( int err ) {
  if( FD_LIKELY( err>=FD_RUNTIME_TXN_ERR_UNBALANCED_TRANSACTION && err<=FD_RUNTIME_TXN_ERR_ACCOUNT_LOADED_TWICE ) ) {
    return (yuca_types_TransactionErrorReason)( -1-err );
  }
  if( err>=FD_RUNTIME_TXN_ERR_BLOCKHASH_FAIL_WRONG_NONCE && err<=FD_RUNTIME_TXN_ERR_BLOCKHASH_NONCE_ALREADY_ADVANCED ) {
    return yuca_types_TransactionErrorReason_BLOCKHASH_NOT_FOUND;
  }
  return yuca_types_TransactionErrorReason_COMMIT_CANCELLED;
}

/* fd_yucacl_result_publish copies res into the next chunk of a result
   link, publishes it (sig FD_YUCACL_RESULT_SIG), and advances
   *out_chunk.  out_idx ULONG_MAX (no yucacl tile) publishes nothing. */

static inline void
fd_yucacl_result_publish( fd_stem_context_t *        stem,
                          ulong                      out_idx,
                          void *                     out_mem,
                          ulong *                    out_chunk,
                          ulong                      out_chunk0,
                          ulong                      out_wmark,
                          fd_yucacl_result_t const * res ) {
  if( FD_UNLIKELY( out_idx==ULONG_MAX ) ) return;
  *(fd_yucacl_result_t *)fd_chunk_to_laddr( out_mem, *out_chunk ) = *res;
  fd_stem_publish( stem, out_idx, FD_YUCACL_RESULT_SIG( res->scheduler_gen, res->ord, res->execution_success ), *out_chunk, sizeof(fd_yucacl_result_t), 0UL, 0UL, fd_frag_meta_ts_comp( fd_tickcount() ) );
  *out_chunk = fd_dcache_compact_next( *out_chunk, sizeof(fd_yucacl_result_t), out_chunk0, out_wmark );
}

/* A committed batch's result is provisional until its microblock is in
   the block: execle carries it after the trailer of the microblock of
   its last transaction, and motor strips it and passes it on once it
   handed the microblock's entry to shred, or answers it as not
   committed if its slot is over (fd_motor_tile_yucacl.h).

     [ fd_txn_p_t ... ][ fd_microblock_trailer_t ][ fd_yucacl_result_t ]

   Only a one transaction microblock carries one: an atomic batch
   executes as a bundle, each member in its own microblock, and a batch
   that is not atomic has one transaction.  The size tells the two
   layouts apart. */

FD_STATIC_ASSERT( sizeof(fd_yucacl_result_t)%sizeof(fd_txn_p_t)!=0UL, yucacl_result_size_unambiguous );
FD_STATIC_ASSERT( sizeof(fd_txn_p_t)+sizeof(fd_microblock_trailer_t)+sizeof(fd_yucacl_result_t)<=FD_EXECLE_POH_MTU, yucacl_result_fits_execle_poh );

/* fd_yucacl_microblock_attach_result appends res to the one transaction
   microblock whose trailer is at trailer and returns the new size. */

static inline ulong
fd_yucacl_microblock_attach_result( fd_microblock_trailer_t *  trailer,
                                    fd_yucacl_result_t const * res ) {
  fd_memcpy( trailer+1, res, sizeof(fd_yucacl_result_t) );
  return sizeof(fd_txn_p_t)+sizeof(fd_microblock_trailer_t)+sizeof(fd_yucacl_result_t);
}

/* fd_yucacl_microblock_strip_result returns the result the *sz byte
   microblock at data carries and removes it from *sz, or NULL if it
   carries none. */

static inline fd_yucacl_result_t const *
fd_yucacl_microblock_strip_result( void const * data,
                                   ulong *      sz ) {
  if( FD_LIKELY( *sz!=sizeof(fd_txn_p_t)+sizeof(fd_microblock_trailer_t)+sizeof(fd_yucacl_result_t) ) ) return NULL;
  *sz -= sizeof(fd_yucacl_result_t);
  return (fd_yucacl_result_t const *)( (uchar const *)data + *sz );
}

/* executed_txn (motor to pack) frags carry the
   signature of a Yuca transaction execle executed, their sig what
   became of it: LANDED if it executed successfully and is in the
   block, UNLANDED if not.  Pack retires the batch it
   tracks by them, and deletes a copy of a landed one it holds.  The
   validator's own transactions are not reported, in or out of client
   mode: pack took each out when it scheduled it, and none is a batch
   member (a pending batch with one's signature is refused in execle:
   already processed). */

#define FD_YUCACL_EXECUTED_TXN_LANDED   (0UL)
#define FD_YUCACL_EXECUTED_TXN_UNLANDED (1UL)

/* fd_yucacl_executed_txn_publish publishes the first signature of each
   Yuca transaction of a microblock on executed_txn, in_block if its
   entry is in the block (its slot not over).  out_idx ULONG_MAX (no
   yucacl tile) publishes nothing. */

static inline void
fd_yucacl_executed_txn_publish( fd_stem_context_t * stem,
                                ulong               out_idx,
                                void *              out_mem,
                                ulong *             out_chunk,
                                ulong               out_chunk0,
                                ulong               out_wmark,
                                fd_txn_p_t const *  txns,
                                ulong               txn_cnt,
                                int                 in_block ) {
  if( FD_LIKELY( out_idx==ULONG_MAX ) ) return;
  for( ulong i=0UL; i<txn_cnt; i++ ) {
    if( FD_LIKELY( txns[ i ].source_tpu!=FD_TXN_M_TPU_SOURCE_YUCA ) ) continue;
    int landed = in_block && !!( txns[ i ].flags & FD_TXN_P_FLAGS_EXECUTE_SUCCESS );
    fd_memcpy( fd_chunk_to_laddr( out_mem, *out_chunk ), fd_txn_get_signatures( TXN(txns+i), txns[ i ].payload ), FD_TXN_SIGNATURE_SZ );
    fd_stem_publish( stem, out_idx, landed ? FD_YUCACL_EXECUTED_TXN_LANDED : FD_YUCACL_EXECUTED_TXN_UNLANDED,
                     *out_chunk, FD_TXN_SIGNATURE_SZ, 0UL, 0UL, fd_frag_meta_ts_comp( fd_tickcount() ) );
    *out_chunk = fd_dcache_compact_next( *out_chunk, FD_TXN_SIGNATURE_SZ, out_chunk0, out_wmark );
  }
}

#endif /* HEADER_fd_src_disco_yucacl_fd_yucacl_result_h */
