#ifndef HEADER_fd_src_discof_motor_fd_motor_tile_yucacl_h
#define HEADER_fd_src_discof_motor_fd_motor_tile_yucacl_h

/* The yucacl part of the motor tile, included once by fd_motor_tile.c:
   motor answers the builder's batches whose transactions reach it.

   A committed batch's result rides the microblock of its last
   transaction (fd_yucacl_result.h).  Motor strips it before its size
   check, and publishes it on poh_yucacl once the microblock's entry
   went to shred.  Every Yuca transaction of a microblock is reported on
   executed_txn, landed or not, entry or not, so pack retires the batch.
   A microblock of a slot motor no longer leads is in no block: its Yuca
   transactions are reported unlanded and its result, if any, answered
   POH_TIMEOUT, never dropped.

   Without the yucacl tile both links are absent (idx ULONG_MAX) and
   none of this publishes. */

#include "../poh/fd_poh.h"
#include "../../disco/yucacl/fd_yucacl_result.h"
#include "../../disco/metrics/fd_metrics.h"

struct fd_motor_yucacl {
  fd_poh_out_t executed_txn_out[ 1 ]; /* idx ULONG_MAX without the yucacl tile */
  fd_poh_out_t result_out[ 1 ];       /* poh_yucacl, likewise */
  ulong        result_published;      /* YucaclResultPublished */
  ulong        stale_answered;        /* YucaclStaleAnswered */
};

typedef struct fd_motor_yucacl fd_motor_yucacl_t;

/* fd_motor_yucacl_burst is motor's STEM_BURST: the footer and the
   alpentick on poh_shred, and with the yucacl tile one executed_txn per
   transaction of a microblock (poh_yucacl is unreliable). */

static inline ulong
fd_motor_yucacl_burst( fd_motor_yucacl_t const * y ) {
  return y->executed_txn_out->idx==ULONG_MAX ? 2UL : fd_ulong_max( 2UL, MAX_TXN_PER_MICROBLOCK );
}

/* fd_motor_yucacl_answer answers the batch whose result res a
   microblock of txn_cnt txns carried (NULL if none) and reports its
   Yuca transactions.  in_block: motor handed the microblock's entry to
   shred.  A result with no entry (its slot over, or nothing executed)
   is answered POH_TIMEOUT: the leader committed nothing of it. */

static inline void
fd_motor_yucacl_answer( fd_motor_yucacl_t *        y,
                        fd_stem_context_t *        stem,
                        fd_yucacl_result_t const * res,
                        fd_txn_p_t const *         txns,
                        ulong                      txn_cnt,
                        int                        in_block ) {
  fd_poh_out_t * eo = y->executed_txn_out;
  fd_poh_out_t * ro = y->result_out;
  if( FD_UNLIKELY( res && ro->idx!=ULONG_MAX ) ) {
    if( FD_LIKELY( in_block ) ) {
      fd_yucacl_result_publish( stem, ro->idx, ro->mem, &ro->chunk, ro->chunk0, ro->wmark, res );
      y->result_published++;
    } else {
      fd_yucacl_result_t timeout = fd_yucacl_result_sched_err( res->seq_id, res->scheduler_gen, res->slot, res->txn_cnt,
                                                               yuca_types_SchedulingError_POH_TIMEOUT );
      timeout.ord          = res->ord;
      timeout.queue_us     = res->queue_us;
      timeout.not_ready_us = res->not_ready_us;
      timeout.head_us      = res->head_us;
      fd_yucacl_result_publish( stem, ro->idx, ro->mem, &ro->chunk, ro->chunk0, ro->wmark, &timeout );
      y->stale_answered++;
    }
  }
  fd_yucacl_executed_txn_publish( stem, eo->idx, eo->mem, &eo->chunk, eo->chunk0, eo->wmark, txns, txn_cnt, in_block );
}

/* fd_motor_yucacl_stale answers the sz byte execle microblock at data,
   of a slot motor no longer leads: nothing of it is in a block. */

static inline void
fd_motor_yucacl_stale( fd_motor_yucacl_t * y,
                       fd_stem_context_t * stem,
                       void const *        data,
                       ulong               sz ) {
  if( FD_LIKELY( y->executed_txn_out->idx==ULONG_MAX ) ) return;
  fd_yucacl_result_t const * res = fd_yucacl_microblock_strip_result( data, &sz );
  if( FD_UNLIKELY( sz<sizeof(fd_microblock_trailer_t) || (sz-sizeof(fd_microblock_trailer_t))%sizeof(fd_txn_p_t) ) ) return;
  fd_motor_yucacl_answer( y, stem, res, data, (sz-sizeof(fd_microblock_trailer_t))/sizeof(fd_txn_p_t), 0 );
}

#endif /* HEADER_fd_src_discof_motor_fd_motor_tile_yucacl_h */
