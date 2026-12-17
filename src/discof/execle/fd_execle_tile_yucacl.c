/* The yucacl part of the execle tile: the result of each Yuca batch
   it executes.  Included once by fd_execle_tile.c after
   fd_execle_tile_t.  A batch that fails is answered at once on
   execle_yucacl; one that committed rides its last microblock to
   motor, which answers it once the microblock's entry went to shred
   (fd_yucacl_result.h). */

#include "../../disco/yucacl/fd_yucacl_result.h"

/* yucacl_result_start starts *res, as if it will commit, if the
   microblock of txn_cnt transactions at txns is a Yuca batch with
   revert_on_error==revert.  An atomic batch arrives as a bundle; one
   that is not atomic is a single transaction (the yucacl tile refuses
   more) on the ordinary path. */

static inline int
yucacl_result_start( fd_execle_tile_t const * ctx,
                     void const *             txns,
                     ulong                    txn_cnt,
                     ulong                    slot,
                     int                      revert,
                     fd_yucacl_result_t *     res ) {
  fd_txn_p_t const * txn = (fd_txn_p_t const *)txns;
  if( FD_LIKELY( !txn_cnt || txn->source_tpu!=FD_TXN_M_TPU_SOURCE_YUCA || ctx->_yucacl.revert_on_error!=revert ) ) return 0;
  if( FD_UNLIKELY( !revert && txn_cnt!=1UL ) ) return 0;
  FD_TEST( txn_cnt<=FD_YUCACL_TXN_MAX );
  *res = fd_yucacl_result_base( ctx->_yucacl.seq_id, ctx->_yucacl.scheduler_gen, slot, (uchar)txn_cnt );
  res->execution_success = 1U;
  res->ord               = ctx->_yucacl.ord;
  res->queue_us          = ctx->_yucacl.queue_us;
  res->not_ready_us      = ctx->_yucacl.not_ready_us;
  res->head_us           = ctx->_yucacl.head_us;
  return 1;
}

/* yucacl_fill_txn_result records what member idx consumed: its
   execution CUs, the fee payer's balance after it (the post-fee
   rollback balance if it failed) and the account data it loaded */

static inline void
yucacl_fill_txn_result( fd_yucacl_result_t * res,
                        ulong                idx,
                        fd_txn_out_t const * txn_out ) {
  uint cus = 0U;
  if( FD_LIKELY( txn_out->details.compute_budget.compute_unit_limit>=txn_out->details.compute_budget.compute_meter ) ) {
    cus = (uint)( txn_out->details.compute_budget.compute_unit_limit - txn_out->details.compute_budget.compute_meter );
  }
  ulong feepayer_balance = txn_out->accounts.fee_payer_rollback_lamports;
  if( FD_LIKELY( !txn_out->err.txn_err && txn_out->accounts.cnt && txn_out->accounts.account[ 0 ] ) ) feepayer_balance = txn_out->accounts.account[ 0 ]->lamports;

  if( FD_LIKELY( txn_out->err.txn_err!=FD_RUNTIME_TXN_ERR_SANITIZE_FAILURE ) ) fd_yucacl_result_mark_sanitize_success( res, idx );
  res->consumed_cus             [ idx ] = cus;
  res->feepayer_balance         [ idx ] = feepayer_balance;
  res->loaded_accounts_data_size[ idx ] = (uint)fd_ulong_min( txn_out->details.loaded_accounts_data_size, (ulong)UINT_MAX );
}

/* yucacl_result_txn records the outcome of a batch that is not atomic,
   before it is committed or cancelled: not committable is not
   committed, committed with an error is committed and failed */

static inline void
yucacl_result_txn( fd_yucacl_result_t * res,
                   fd_txn_out_t const * txn_out ) {
  yuca_types_TransactionErrorReason err = fd_yucacl_txn_err_from_runtime_err( txn_out->err.txn_err );
  if(      FD_UNLIKELY( !txn_out->err.is_committable                     ) ) fd_yucacl_result_mark_not_committed_txn_error( res, 0UL, err );
  else if( FD_UNLIKELY( txn_out->err.txn_err!=FD_RUNTIME_EXECUTE_SUCCESS ) ) fd_yucacl_result_add_txn_error( res, 0UL, err );
  yucacl_fill_txn_result( res, 0UL, txn_out );
}

static inline void
yucacl_publish_result( fd_execle_tile_t *         ctx,
                       fd_stem_context_t *        stem,
                       fd_yucacl_result_t const * res ) {
  fd_yucacl_result_publish( stem, ctx->out_yucacl->idx, ctx->out_yucacl->mem, &ctx->out_yucacl->chunk,
                            ctx->out_yucacl->chunk0, ctx->out_yucacl->wmark, res );
}

/* yucacl_bundle_failed_result answers an atomic batch that failed at
   failed_idx (setup_bundle 0 if its accounts could not be prepared):
   the others cancelled */

static inline void
yucacl_bundle_failed_result( fd_execle_tile_t *   ctx,
                             fd_stem_context_t *  stem,
                             fd_yucacl_result_t * res,
                             ulong                txn_cnt,
                             ulong                failed_idx,
                             int                  setup_bundle ) {
  res->execution_success = 0U;
  for( ulong i=0UL; i<txn_cnt; i++ ) {
    if( FD_LIKELY( i!=failed_idx || ctx->txn_out[ failed_idx ].err.txn_err!=FD_RUNTIME_TXN_ERR_SANITIZE_FAILURE ) ) fd_yucacl_result_mark_sanitize_success( res, i );
    fd_yucacl_result_add_txn_error( res, i, yuca_types_TransactionErrorReason_COMMIT_CANCELLED );
  }
  fd_yucacl_result_set_txn_error( res, failed_idx, fd_yucacl_txn_err_from_runtime_err( ctx->txn_out[ failed_idx ].err.txn_err ) );
  if( FD_LIKELY( setup_bundle ) ) for( ulong i=0UL; i<=failed_idx; i++ ) yucacl_fill_txn_result( res, i, &ctx->txn_out[ i ] );
  yucacl_publish_result( ctx, stem, res );
}
