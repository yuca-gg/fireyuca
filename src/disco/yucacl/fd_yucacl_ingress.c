/* fd_yucacl_ingress.c tracks the builders' batches queued for verify by
   the slot they are for, against the slot's end as pack's leader state
   gives it (see fd_yucacl_private.h): a slot is tracked from the first
   leader state that names it or the first batch for it, direct mapped
   by slot, counted in SlotIngress FD_YUCACL_INGRESS_RETAIN_NS after its
   end (after its first batch if no leader state named it), and kept
   after that so a late batch is not counted as another slot.  A batch
   "came by the end" if its message arrived at or before slot_end_ns. */

#include "fd_yucacl_private.h"

static void
fd_yucacl_ingress_done( fd_yucacl_tile_t *    ctx,
                        fd_yucacl_ingress_t * in ) {
  ulong result;
  if(      !in->first_rx_ns                  ) result = in->slot_end_ns ? FD_METRICS_ENUM_YUCACL_SLOT_INGRESS_V_NO_INGRESS_IDX
                                                                        : FD_METRICS_ENUM_YUCACL_SLOT_INGRESS_V_UNKNOWN_SLOT_END_IDX;
  else if( !in->slot_end_ns                  ) result = FD_METRICS_ENUM_YUCACL_SLOT_INGRESS_V_UNKNOWN_SLOT_END_IDX;
  else if( in->first_rx_ns<=in->slot_end_ns  ) result = FD_METRICS_ENUM_YUCACL_SLOT_INGRESS_V_FIRST_BEFORE_END_IDX;
  else                                         result = FD_METRICS_ENUM_YUCACL_SLOT_INGRESS_V_FIRST_AFTER_END_IDX;
  ctx->metrics.slot_ingress[ result ]++;
  in->done = 1;
  /* One line per leader slot: a slot only batches named, of the
     builder's choosing, logs nothing */
  if( !in->slot_end_ns ) return;
  if( !in->first_rx_ns ) {
    FD_LOG_INFO(( "yucacl: slot %lu: no builder transaction", in->slot ));
  } else {
    FD_LOG_INFO(( "yucacl: slot %lu: %lu builder transactions, the first %+ld us from its end",
                  in->slot, in->txn_cnt, ( in->first_rx_ns-in->slot_end_ns )/1000L ));
  }
}

/* fd_yucacl_ingress_get returns slot's entry, counting the slot it
   replaces if it was not yet */

static fd_yucacl_ingress_t *
fd_yucacl_ingress_get( fd_yucacl_tile_t * ctx,
                       ulong              slot ) {
  fd_yucacl_ingress_t * in = &ctx->ingress[ slot & (FD_YUCACL_INGRESS_CNT-1UL) ];
  if( FD_LIKELY( in->slot==slot ) ) return in;
  if( in->slot!=ULONG_MAX && !in->done ) fd_yucacl_ingress_done( ctx, in );
  *in = (fd_yucacl_ingress_t){ .slot = slot };
  return in;
}

void
fd_yucacl_ingress_leader( fd_yucacl_tile_t * ctx,
                          ulong              slot,
                          long               slot_end_ns,
                          int                owned ) {
  if( FD_UNLIKELY( slot==ULONG_MAX ) ) return;
  fd_yucacl_ingress_t * in = fd_yucacl_ingress_get( ctx, slot );
  if( FD_UNLIKELY( in->done ) ) return;
  in->slot_end_ns = slot_end_ns;
  in->owned       = (uchar)!!owned;
  if( owned && ctx->active_idx!=ULONG_MAX ) in->owner_gen = ctx->session[ ctx->active_idx ].scheduler_gen;
}

void
fd_yucacl_ingress_disown( fd_yucacl_tile_t * ctx,
                          ulong              slot,
                          long               now ) {
  if( FD_UNLIKELY( slot==ULONG_MAX ) ) return;
  fd_yucacl_ingress_t * in = &ctx->ingress[ slot & (FD_YUCACL_INGRESS_CNT-1UL) ];
  if( in->slot==slot && ( !in->slot_end_ns || now<in->slot_end_ns ) ) in->owned = 0;
}

void
fd_yucacl_ingress_reclaim( fd_yucacl_tile_t * ctx,
                           ulong              slot ) {
  fd_yucacl_ingress_t * in = &ctx->ingress[ slot & (FD_YUCACL_INGRESS_CNT-1UL) ];
  if( in->slot==slot && !in->ended ) {
    in->owned     = 0;
    in->reclaimed = 1;
  }
}

void
fd_yucacl_ingress_batch( fd_yucacl_tile_t * ctx,
                         ulong              slot,
                         long               rx_ns,
                         ulong              txn_cnt ) {
  if( FD_UNLIKELY( slot==ULONG_MAX ) ) return;
  fd_yucacl_ingress_t * in = fd_yucacl_ingress_get( ctx, slot );
  ulong when = !in->slot_end_ns             ? FD_METRICS_ENUM_YUCACL_SLOT_END_V_UNKNOWN_IDX    :
               rx_ns<=in->slot_end_ns       ? FD_METRICS_ENUM_YUCACL_SLOT_END_V_BEFORE_END_IDX :
                                              FD_METRICS_ENUM_YUCACL_SLOT_END_V_AFTER_END_IDX;
  ctx->metrics.slot_ingress_txn[ when ] += txn_cnt;
  if( when==FD_METRICS_ENUM_YUCACL_SLOT_END_V_BEFORE_END_IDX ) in->last_rx_ns = fd_long_max( in->last_rx_ns, rx_ns );
  in->last_any_rx_ns = fd_long_max( in->last_any_rx_ns, rx_ns );
  if( FD_UNLIKELY( in->done ) ) return;
  if( !in->first_rx_ns ) in->first_rx_ns = rx_ns;
  in->txn_cnt += txn_cnt;
}

void
fd_yucacl_ingress_poll( fd_yucacl_tile_t * ctx,
                        long               now ) {
  for( ulong i=0UL; i<FD_YUCACL_INGRESS_CNT; i++ ) {
    fd_yucacl_ingress_t * in = &ctx->ingress[ i ];
    if( in->slot==ULONG_MAX || in->done ) continue;
    if( !in->ended && in->slot_end_ns && now>=in->slot_end_ns ) {
      in->ended = 1;
      if( in->reclaimed ) ctx->metrics.healthy_slot[ FD_METRICS_ENUM_YUCACL_HEALTHY_SLOT_V_RECLAIMED_IDX ]++;
      if( in->owned ) {
        int fresh = in->first_rx_ns && in->first_rx_ns<=in->slot_end_ns;
        ctx->metrics.healthy_slot[ fresh ? FD_METRICS_ENUM_YUCACL_HEALTHY_SLOT_V_FRESH_WORK_IDX
                                         : FD_METRICS_ENUM_YUCACL_HEALTHY_SLOT_V_NO_FRESH_WORK_IDX ]++;
        if( in->last_rx_ns ) fd_histf_sample( ctx->metrics.ingress_lead, (ulong)fd_long_max( in->slot_end_ns-in->last_rx_ns, 0L ) ); /* a later state may move the end */
      }
    }
    long from = in->slot_end_ns ? in->slot_end_ns : in->first_rx_ns;
    if( from && now-from>=FD_YUCACL_INGRESS_RETAIN_NS ) fd_yucacl_ingress_done( ctx, in );
  }
}

ulong
fd_yucacl_ingress_current( fd_yucacl_tile_t const * ctx ) {
  ulong slot = ctx->leader_state.slot;
  if( slot==ULONG_MAX ) return FD_METRICS_ENUM_YUCACL_CURRENT_INGRESS_V_NO_INGRESS_IDX;
  fd_yucacl_ingress_t const * in = &ctx->ingress[ slot & (FD_YUCACL_INGRESS_CNT-1UL) ];
  if( in->slot!=slot || !in->first_rx_ns ) return FD_METRICS_ENUM_YUCACL_CURRENT_INGRESS_V_NO_INGRESS_IDX;
  if( !in->slot_end_ns                   ) return FD_METRICS_ENUM_YUCACL_CURRENT_INGRESS_V_SLOT_END_UNKNOWN_IDX;
  return in->first_rx_ns<=in->slot_end_ns ? FD_METRICS_ENUM_YUCACL_CURRENT_INGRESS_V_BEFORE_END_IDX
                                          : FD_METRICS_ENUM_YUCACL_CURRENT_INGRESS_V_AFTER_END_IDX;
}
