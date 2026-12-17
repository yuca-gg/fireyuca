/* fd_yucacl_report.c sends the builder that owned a leader slot what the
   leader counted in it, a ClientSlotReport (see fd_yucacl_private.h):
   pack's counts of the slot (fd_yucacl_slot_t) and the tile's own from
   the slot's first leader state to pack closing it. */

#include "fd_yucacl_private.h"
#include "../metrics/fd_metrics.h"

FD_STATIC_ASSERT( FD_METRICS_ENUM_YUCACL_BUNDLE_DROP_CNT==3UL, yucacl_report_bundle_drop );
FD_STATIC_ASSERT( sizeof(((yuca_types_ClientSlotReport *)0)->dropped_sigs     )==sizeof(((fd_yucacl_slot_t *)0)->sig             ), yucacl_report_sigs );
FD_STATIC_ASSERT( sizeof(((yuca_types_ClientSlotReport *)0)->held_outside_sigs)==sizeof(((fd_yucacl_slot_t *)0)->held_outside_sig), yucacl_report_sigs );
FD_STATIC_ASSERT( 12UL+yuca_types_ClientSlotReport_size+5UL<=FD_YUCACL_BUF_MAX, yucacl_report_fits ); /* in a SchedulerMessage, with the gRPC header */

#define SLOT_REPORT( v ) FD_METRICS_ENUM_YUCACL_SLOT_REPORT_V_##v##_IDX

static inline uint
fd_yucacl_report_u32( ulong v ) {
  return (uint)fd_ulong_min( v, UINT_MAX );
}

/* fd_yucacl_report_cum reads the cumulative counts a report takes its
   deltas from.  The bundle and execle tiles' are as of their last
   metrics write. */

static void
fd_yucacl_report_cum( fd_yucacl_tile_t const * ctx,
                      ulong                    cum[ static FD_YUCACL_REPORT_CUM_CNT ] ) {
  fd_yucacl_metrics_t const * m = &ctx->metrics;
  memset( cum, 0, FD_YUCACL_REPORT_CUM_CNT*sizeof(ulong) );
  for( ulong i=0UL; i<FD_METRICS_ENUM_YUCACL_BUNDLE_STREAM_CNT; i++ ) cum[ FD_YUCACL_REPORT_BUNDLES_FORWARDED ] += m->bundle_sent[ i ];
  for( ulong i=0UL; i<FD_METRICS_ENUM_YUCACL_BUNDLE_DROP_CNT;   i++ ) cum[ FD_YUCACL_REPORT_BUNDLES_DROPPED+i ]  = m->bundle_dropped[ i ];
  cum[ FD_YUCACL_REPORT_TXNS_FORWARDED   ] = m->local_txn[ FD_METRICS_ENUM_YUCACL_LOCAL_TXN_V_FORWARDED_IDX     ];
  cum[ FD_YUCACL_REPORT_TXNS_FWD_DROPPED ] = m->local_txn[ FD_METRICS_ENUM_YUCACL_LOCAL_TXN_V_NO_SESSION_IDX    ] +
                                             m->local_txn[ FD_METRICS_ENUM_YUCACL_LOCAL_TXN_V_NO_CAPABILITY_IDX ] +
                                             m->local_txn[ FD_METRICS_ENUM_YUCACL_LOCAL_TXN_V_QUEUE_FULL_IDX    ] +
                                             m->local_txn[ FD_METRICS_ENUM_YUCACL_LOCAL_TXN_V_OVERSIZE_IDX      ] +
                                             m->local_txn[ FD_METRICS_ENUM_YUCACL_LOCAL_TXN_V_WINDOW_ENDED_IDX  ];
  if( FD_LIKELY( ctx->bundle_metrics ) ) {
    cum[ FD_YUCACL_REPORT_BE_BUNDLES_RX ] = ctx->bundle_metrics[ MIDX( COUNTER, BUNDLE, BUNDLE_RX         ) ];
    cum[ FD_YUCACL_REPORT_BE_PACKETS_RX ] = ctx->bundle_metrics[ MIDX( COUNTER, BUNDLE, STANDALONE_TXN_RX ) ];
  }
  for( ulong i=0UL; i<ctx->execle_cnt; i++ ) {
    cum[ FD_YUCACL_REPORT_EXECLE_BUSY_TICKS ] += fd_metrics_enum_group_sum( ctx->execle_metrics[ i ]+MIDX( COUNTER, TILE, REGIME_DURATION_NANOS ),
                                                                            FD_METRICS_ENUM_TILE_REGIME_G_BUSY_MASK );
  }
}

void
fd_yucacl_report_open( fd_yucacl_tile_t * ctx,
                       ulong              slot ) {
  fd_yucacl_ingress_t * in = &ctx->ingress[ slot & (FD_YUCACL_INGRESS_CNT-1UL) ];
  if( FD_LIKELY( in->slot==slot ) ) fd_yucacl_report_cum( ctx, in->report_base );
}

void
fd_yucacl_report_slot( fd_yucacl_tile_t *       ctx,
                       fd_yucacl_slot_t const * slot,
                       long                     now ) {
  fd_yucacl_ingress_t const * in = &ctx->ingress[ slot->slot & (FD_YUCACL_INGRESS_CNT-1UL) ];
  if( FD_UNLIKELY( !slot->owned || in->slot!=slot->slot || !in->owned ) ) {
    ctx->metrics.slot_report[ SLOT_REPORT( NOT_OWNED ) ]++;
    return;
  }
  ulong d[ FD_YUCACL_REPORT_CUM_CNT ];
  fd_yucacl_report_cum( ctx, d );
  for( ulong i=0UL; i<FD_YUCACL_REPORT_CUM_CNT; i++ ) d[ i ] -= in->report_base[ i ];
  if( FD_UNLIKELY( ctx->report_cnt==FD_YUCACL_REPORT_MAX ) ) {
    ctx->report_head = (ctx->report_head+1UL) % FD_YUCACL_REPORT_MAX;
    ctx->report_cnt--;
    ctx->metrics.slot_report[ SLOT_REPORT( QUEUE_FULL ) ]++;
  }
  fd_yucacl_report_t * report = &ctx->report[ (ctx->report_head+ctx->report_cnt) % FD_YUCACL_REPORT_MAX ];
  ctx->report_cnt++;
  report->due_ns        = now+FD_YUCACL_REPORT_DELAY_NS;
  report->scheduler_gen = in->owner_gen;

  yuca_types_ClientSlotReport * msg = &report->msg;
  *msg = (yuca_types_ClientSlotReport)yuca_types_ClientSlotReport_init_zero;
  msg->slot                = slot->slot;
  msg->local_held_count    = 6;
  msg->batches_count       = 6;
  msg->wait_us_count       = 6;
  for( ulong i=0UL; i<6UL; i++ ) {
    msg->local_held   [ i ] = fd_yucacl_report_u32( slot->local_held   [ i ] );
    msg->batches      [ i ] = fd_yucacl_report_u32( slot->batch        [ i ] );
    msg->wait_us      [ i ] = slot->wait_ns[ i ]/1000UL;
  }
  msg->bundles_dropped_count = 3;
  msg->head_conflict_count   = 3;
  for( ulong i=0UL; i<3UL; i++ ) {
    msg->bundles_dropped[ i ] = fd_yucacl_report_u32( d[ FD_YUCACL_REPORT_BUNDLES_DROPPED+i ] );
    msg->head_conflict  [ i ] = fd_yucacl_report_u32( slot->head_conflict[ i ] );
  }
  msg->be_bundles_rx           = fd_yucacl_report_u32( d[ FD_YUCACL_REPORT_BE_BUNDLES_RX     ] );
  msg->be_packets_rx           = fd_yucacl_report_u32( d[ FD_YUCACL_REPORT_BE_PACKETS_RX     ] );
  msg->bundles_forwarded       = fd_yucacl_report_u32( d[ FD_YUCACL_REPORT_BUNDLES_FORWARDED ] );
  msg->txns_forwarded          = fd_yucacl_report_u32( d[ FD_YUCACL_REPORT_TXNS_FORWARDED    ] );
  msg->txns_fwd_dropped        = fd_yucacl_report_u32( d[ FD_YUCACL_REPORT_TXNS_FWD_DROPPED  ] );
  msg->first_schedule_delay_us = fd_yucacl_report_u32( (ulong)fd_long_max( slot->first_schedule_delay_ns, 0L )/1000UL );
  msg->execle_busy_us          = (ulong)( (double)d[ FD_YUCACL_REPORT_EXECLE_BUSY_TICKS ]/ctx->tick_per_ns )/1000UL;
  msg->dropped_sampled         = fd_yucacl_report_u32( slot->sig_sampled );
  msg->dropped_sigs_count      = (pb_size_t)fd_ulong_min( slot->sig_sampled, FD_YUCACL_SLOT_SIG_MAX );
  fd_memcpy( msg->dropped_sigs, slot->sig, 64UL*msg->dropped_sigs_count );
  msg->held_outside_sampled    = fd_yucacl_report_u32( slot->held_outside_sampled );
  msg->held_outside_sigs_count = (pb_size_t)fd_ulong_min( slot->held_outside_sampled, FD_YUCACL_SLOT_SIG_MAX );
  fd_memcpy( msg->held_outside_sigs, slot->held_outside_sig, 64UL*msg->held_outside_sigs_count );
}

void
fd_yucacl_report_step( fd_yucacl_tile_t * ctx,
                       long               now ) {
  while( ctx->report_cnt ) {
    fd_yucacl_report_t * report = &ctx->report[ ctx->report_head ];
    if( FD_LIKELY( now<report->due_ns ) ) return;
    fd_yucacl_session_t * sess = ctx->halted || !ctx->enabled ? NULL : fd_yucacl_result_session( ctx, report->scheduler_gen );
    int outcome;
    if(      FD_UNLIKELY( !sess || !sess->live || !sess->stream       ) ) outcome = SLOT_REPORT( NO_SESSION );
    else if( FD_UNLIKELY( !( sess->caps & FD_YUCACL_CAP_SLOT_REPORT ) ) ) outcome = SLOT_REPORT( NO_CAPABILITY );
    else {

      /* The batches that came after the slot's end are in by now */
      fd_yucacl_ingress_t const * in = &ctx->ingress[ report->msg.slot & (FD_YUCACL_INGRESS_CNT-1UL) ];
      if( FD_LIKELY( in->slot==report->msg.slot && in->slot_end_ns && in->last_any_rx_ns ) ) {
        report->msg.last_ingress_lead_us = (int)fd_long_max( fd_long_min( ( in->slot_end_ns-in->last_any_rx_ns )/1000L, INT_MAX ), INT_MIN );
      }
      yuca_api_SchedulerMessage msg = yuca_api_SchedulerMessage_init_zero;
      msg.which_versioned_msg                     = yuca_api_SchedulerMessage_v0_tag;
      msg.versioned_msg.v0.which_msg              = yuca_api_SchedulerMessageV0_client_slot_report_tag;
      msg.versioned_msg.v0.msg.client_slot_report = report->msg;
      if( FD_UNLIKELY( fd_grpc_client_stream_send_is_blocked( sess->grpc_client ) ||
                       !fd_grpc_client_stream_send_msg( sess->grpc_client, sess->stream, &yuca_api_SchedulerMessage_msg, &msg ) ) ) {
        report->due_ns = now+FD_YUCACL_REPORT_RETRY_NS; /* not at every step: its deadline is in the past */
        return;
      }
      outcome = SLOT_REPORT( SENT );
    }
    ctx->metrics.slot_report[ outcome ]++;
    ctx->report_head = (ctx->report_head+1UL) % FD_YUCACL_REPORT_MAX;
    ctx->report_cnt--;
  }
}

long
fd_yucacl_report_deadline( fd_yucacl_tile_t const * ctx ) {
  return ctx->report_cnt ? ctx->report[ ctx->report_head ].due_ns : LONG_MAX;
}
