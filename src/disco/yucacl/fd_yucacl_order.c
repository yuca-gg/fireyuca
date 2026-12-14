/* fd_yucacl_order.c keeps a COMMITTED from reaching its builder before
   the answer of any batch the leader decided before it (fd_yucacl.h,
   ord).

   The tile reads its result links round robin, so it can read a batch's
   COMMITTED from poh_yucacl before the refusal of an earlier batch,
   already published on pack_yucacl or execle_yucacl.  A COMMITTED stays
   in its link (before_frag) until the tile read every smaller number;
   any other answer goes at once.  The producers publish every smaller
   number before the COMMITTED: pack makes no batch ready while it holds
   an unpublished answer, execle publishes a failure before the batch's
   microblock goes to motor, and motor answers in pack's order.  So if
   every other result link has nothing left to read and a smaller
   number is still missing, its answer was lost (an overrun, a drop): a
   gap.  The builder would then see the COMMITTED with an earlier batch
   unanswered, so the session closes (ResultGap), as for a dropped
   result.  A COMMITTED held FD_YUCACL_ORDER_HOLD_NS with the links never
   caught up is a gap too, but the clock waits while a link holds a
   result for a full queue (fd_yucacl_result_hold). */

#include "fd_yucacl_private.h"

static inline int
fd_yucacl_ord_seen( fd_yucacl_tile_t const * ctx,
                    uint                     n ) {
  ulong i = (ulong)n & (FD_YUCACL_ORD_WINDOW-1UL);
  return !!( ctx->ord_seen[ i>>6 ] & (1UL<<(i&63UL)) );
}

static inline void
fd_yucacl_ord_set( fd_yucacl_tile_t * ctx,
                   uint               n,
                   int                seen ) {
  ulong i = (ulong)n & (FD_YUCACL_ORD_WINDOW-1UL);
  ctx->ord_seen[ i>>6 ] = fd_ulong_if( seen, ctx->ord_seen[ i>>6 ] | (1UL<<(i&63UL)), ctx->ord_seen[ i>>6 ] & ~(1UL<<(i&63UL)) );
}

/* fd_yucacl_ord_skip moves ord_next to n, counting the numbers it passes
   that were never read */

static void
fd_yucacl_ord_skip( fd_yucacl_tile_t * ctx,
                    uint               n ) {
  while( (int)( n-ctx->ord_next )>0 ) {
    if( !fd_yucacl_ord_seen( ctx, ctx->ord_next ) ) ctx->metrics.result_skipped++;
    fd_yucacl_ord_set( ctx, ctx->ord_next, 0 );
    ctx->ord_next++;
  }
}

/* fd_yucacl_order_caught_up: every result link but in_idx has nothing
   left to read.  A link overrun since its last read is not (its line is
   newer than the tile's next seq): the safe side. */

static int
fd_yucacl_order_caught_up( fd_yucacl_tile_t const * ctx,
                           ulong                    in_idx ) {
  for( ulong j=0UL; j<ctx->in_cnt; j++ ) {
    if( j==in_idx || ctx->in_kind[ j ]==FD_YUCACL_IN_KIND_BUNDLE || !ctx->result_in_mcache[ j ] ) continue;
    fd_frag_meta_t const * mcache = ctx->result_in_mcache[ j ];
    ulong                  e      = ctx->result_in_seq[ j ];
    ulong                  s      = FD_VOLATILE_CONST( mcache[ fd_mcache_line_idx( e, fd_mcache_depth( mcache ) ) ].seq );
    if( fd_seq_ge( s, e ) ) return 0;
  }
  return 1;
}

/* Unlike fd_yucacl_order_caught_up, a link counts as having a frag to
   read only if its line holds exactly the tile's next seq: a link that
   overran and went quiet (its line newer, never read again) would
   otherwise look busy for good, and the step it holds back would wait
   for a deadline.  Any doubt steps. */

int
fd_yucacl_order_drained( fd_yucacl_tile_t const * ctx ) {
  for( ulong j=0UL; j<ctx->in_cnt; j++ ) {
    fd_frag_meta_t const * mcache = ctx->result_in_mcache[ j ];
    if( !mcache ) continue; /* bundle_yucacl */
    ulong e = ctx->result_in_seq[ j ];
    ulong s = FD_VOLATILE_CONST( mcache[ fd_mcache_line_idx( e, fd_mcache_depth( mcache ) ) ].seq );
    if( FD_UNLIKELY( s==e && ctx->result_held_seq[ j ]!=e && ctx->ord_held_seq[ j ]!=e ) ) return 0;
  }
  return 1;
}

int
fd_yucacl_order_hold( fd_yucacl_tile_t * ctx,
                      ulong              in_idx,
                      ulong              seq,
                      ulong              sig ) {
  uint n = FD_YUCACL_RESULT_SIG_ORD( sig );
  if( FD_LIKELY( !FD_YUCACL_RESULT_SIG_COMMITTED( sig ) || (int)( n-ctx->ord_next )<=0 ) ) {
    ctx->ord_held_seq[ in_idx ] = ULONG_MAX;
    return 0;
  }

  long now = fd_yucacl_now( ctx );
  if( FD_UNLIKELY( ctx->ord_held_seq[ in_idx ]!=seq ) ) {
    ctx->ord_held_seq  [ in_idx ] = seq;
    ctx->ord_held_since[ in_idx ] = now;
    ctx->metrics.result_reordered++;
  }
  for( ulong j=0UL; j<ctx->in_cnt; j++ ) {
    if( FD_UNLIKELY( ctx->result_held_seq[ j ]!=ULONG_MAX ) ) ctx->ord_held_since[ in_idx ] = now; /* a full queue holds one back */
  }
  int timed_out = now-ctx->ord_held_since[ in_idx ]>=FD_YUCACL_ORDER_HOLD_NS;
  if( FD_LIKELY( !timed_out && !fd_yucacl_order_caught_up( ctx, in_idx ) ) ) return -1;

  /* A gap: the answers before n are not coming */
  ctx->metrics.result_gap[ timed_out ? FD_METRICS_ENUM_YUCACL_RESULT_GAP_V_TIMED_OUT_IDX : FD_METRICS_ENUM_YUCACL_RESULT_GAP_V_CAUGHT_UP_IDX ]++;
  FD_LOG_WARNING(( "yucacl: answers %u to %u never came before the COMMITTED %u (%s)", ctx->ord_next, n-1U, n,
                    timed_out ? "it waited too long" : "nothing left to read" ));
  fd_yucacl_ord_skip( ctx, n );
  for( ulong i=0UL; i<ctx->session_cnt; i++ ) {
    fd_yucacl_session_t * sess = &ctx->session[ i ];
    if( sess->scheduler_gen==FD_YUCACL_RESULT_SIG_GEN( sig ) && sess->stream && sess->live ) fd_yucacl_fail( sess, FD_METRICS_ENUM_YUCACL_DISCONNECT_V_RESULT_GAP_IDX );
  }
  ctx->ord_held_seq[ in_idx ] = ULONG_MAX;
  return 0;
}

void
fd_yucacl_order_read( fd_yucacl_tile_t * ctx,
                      ulong              in_idx,
                      ulong              seq,
                      ulong              sig,
                      ulong              tspub ) {
  ctx->result_in_seq[ in_idx ] = seq+1UL;
  if( FD_UNLIKELY( !FD_YUCACL_SIG_IS_RESULT( sig ) ) ) return;

  long now_ticks = fd_tickcount();
  long lag_ticks = now_ticks-fd_frag_meta_ts_decomp( tspub, now_ticks );
  fd_histf_sample( ctx->metrics.result_lag[ ctx->result_in_src[ in_idx ] ], (ulong)( (double)fd_long_max( lag_ticks, 0L )/ctx->tick_per_ns ) );

  uint n = FD_YUCACL_RESULT_SIG_ORD( sig );
  if( FD_UNLIKELY( (int)( n-ctx->ord_next )<0 ) ) return; /* passed over in a gap */
  if( FD_UNLIKELY( (ulong)( n-ctx->ord_next )>=FD_YUCACL_ORD_WINDOW ) ) fd_yucacl_ord_skip( ctx, n-(uint)FD_YUCACL_ORD_WINDOW+1U );
  fd_yucacl_ord_set( ctx, n, 1 );
  while( fd_yucacl_ord_seen( ctx, ctx->ord_next ) ) {
    fd_yucacl_ord_set( ctx, ctx->ord_next, 0 );
    ctx->ord_next++;
  }
}
