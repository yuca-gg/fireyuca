#ifndef HEADER_fd_src_disco_bundle_fd_bundle_tile_yucacl_h
#define HEADER_fd_src_disco_bundle_fd_bundle_tile_yucacl_h

/* yucacl part of the bundle tile, included once by fd_bundle_tile.c:
   with the yucacl tile, every Jito bundle also goes to it, one
   fd_yucacl_bundle_t frag on bundle_yucacl, which forwards it to the
   Yuca builder; pack gets it as before.  bundle_yucacl is
   unreliable, so that a slow yucacl tile never holds bundle_verif
   back, yet a teed bundle is never overrun: the tile keeps its own
   credit from the yucacl tile's fseq of the link, and the bundle waits
   for it. */

#include "fd_bundle_tile_private.h"
#include "../yucacl/fd_yucacl.h"
#include "../topo/fd_topo.h"
#include "../../tango/fseq/fd_fseq.h"
#include "../../util/pod/fd_pod.h"

FD_STATIC_ASSERT( FD_BUNDLE_CLIENT_MAX_TXN_PER_BUNDLE==FD_YUCACL_BUNDLE_TXN_MAX, yucacl_bundle_txns );

static inline int
fd_bundle_tile_yucacl_full( fd_bundle_tile_t const *  ctx,
                            fd_stem_context_t const * stem ) {
  ulong cons = fd_fseq_query( ctx->yucacl_fseq );
  cons = fd_ulong_if( cons==ULONG_MAX, 0UL, cons ); /* the fseq boot value */
  return fd_seq_diff( stem->seqs[ ctx->yucacl_out.idx ], cons )>=(long)stem->depths[ ctx->yucacl_out.idx ];
}

/* fd_bundle_tile_yucacl_tee tees the bundle at the head of pending_txns
   to the yucacl tile, leaving pending_txns as it is.  Relayer packets
   are not teed.  Returns 0 if the bundle must wait for the yucacl
   tile's credit: the tile then spins (*opt_poll_in 0) rather than
   parks, as no credit return of an unreliable link wakes it. */

static inline int
fd_bundle_tile_yucacl_tee( fd_bundle_tile_t *  ctx,
                           fd_stem_context_t * stem,
                           int *               opt_poll_in ) {
  if( FD_LIKELY( ctx->yucacl_out.idx==ULONG_MAX ) ) return 1;
  fd_bundle_pending_txn_t const * head = pending_txn_peek_head_const( ctx->pending_txns );
  if( head->sig!=1UL ) return 1;
  if( FD_UNLIKELY( fd_bundle_tile_yucacl_full( ctx, stem ) ) ) {
    *opt_poll_in = 0;
    return 0;
  }

  fd_yucacl_bundle_t * b = fd_chunk_to_laddr( ctx->yucacl_out.mem, ctx->yucacl_out.chunk );
  b->bundle_id      = head->bundle_seq;
  b->commission     = head->commission;
  b->be_rx_delay_us = head->be_rx_delay_us;
  b->rx_ns          = head->first_seen_nanos;
  fd_memcpy( b->commission_pubkey, head->commission_pubkey, 32UL );
  ulong pending_cnt = pending_txn_cnt( ctx->pending_txns );
  ulong txn_cnt     = 0UL;
  for( ; txn_cnt<pending_cnt; txn_cnt++ ) {
    fd_bundle_pending_txn_t const * txn = pending_txn_peek_index_const( ctx->pending_txns, txn_cnt );
    if( txn->sig!=1UL || txn->bundle_seq!=head->bundle_seq ) break;
    if( FD_LIKELY( txn_cnt<FD_YUCACL_BUNDLE_TXN_MAX ) ) {
      b->txn[ txn_cnt ].payload_sz = txn->payload_sz;
      fd_memcpy( b->txn[ txn_cnt ].payload, txn->payload, txn->payload_sz );
    }
  }
  if( FD_UNLIKELY( txn_cnt!=head->bundle_txn_cnt || txn_cnt>FD_YUCACL_BUNDLE_TXN_MAX ) ) {
    /* A partial bundle must never reach the builder: the client counts
       in bundle_txn_cnt a packet it then skips (empty or oversize) or
       stops at (undecodable) */
    FD_LOG_WARNING(( "not teeing bundle %lu to yucacl: %lu of its %lu transactions", head->bundle_seq, txn_cnt, head->bundle_txn_cnt ));
    return 1;
  }
  b->txn_cnt = txn_cnt;

  fd_stem_publish( stem, ctx->yucacl_out.idx, 0UL, ctx->yucacl_out.chunk, sizeof(fd_yucacl_bundle_t), 0UL, 0UL,
                   (ulong)fd_frag_meta_ts_comp( fd_bundle_now( ctx ) ) );
  ctx->yucacl_out.chunk = fd_dcache_compact_next( ctx->yucacl_out.chunk, sizeof(fd_yucacl_bundle_t), ctx->yucacl_out.chunk0, ctx->yucacl_out.wmark );
  return 1;
}

/* fd_bundle_tile_yucacl_init joins bundle_yucacl and the yucacl tile's
   fseq of it, if the topology has them. */

static inline void
fd_bundle_tile_yucacl_init( fd_bundle_tile_t *     ctx,
                            fd_topo_t const *      topo,
                            fd_topo_tile_t const * tile ) {
  /* The block engine's builder report, for pack's crank */
  ulong fee_obj_id = fd_pod_query_ulong( topo->props, "yucacl_fee", ULONG_MAX );
  ctx->yucacl_fee = fee_obj_id==ULONG_MAX ? NULL : fd_fseq_app_laddr( fd_fseq_join( fd_topo_obj_laddr( topo, fee_obj_id ) ) );

  ulong out_idx = fd_topo_find_tile_out_link( topo, tile, "bundle_yucacl", tile->kind_id );
  if( FD_LIKELY( out_idx==ULONG_MAX ) ) {
    ctx->yucacl_out = (fd_bundle_out_ctx_t){ .idx = ULONG_MAX };
    return;
  }
  fd_topo_link_t const * link = &topo->links[ tile->out_link_id[ out_idx ] ];
  FD_TEST( link->mtu==sizeof(fd_yucacl_bundle_t) );
  fd_wksp_t * mem = topo->workspaces[ topo->objs[ link->dcache_obj_id ].wksp_id ].wksp;
  ulong       c0  = fd_dcache_compact_chunk0( mem, link->dcache );
  ctx->yucacl_out = (fd_bundle_out_ctx_t){ .idx = out_idx, .mem = mem, .chunk0 = c0, .chunk = c0,
                                           .wmark = fd_dcache_compact_wmark( mem, link->dcache, link->mtu ) };

  ulong yucacl_idx = fd_topo_find_tile( topo, "yucacl", 0UL );
  FD_TEST( yucacl_idx!=ULONG_MAX );
  fd_topo_tile_t const * yucacl = &topo->tiles[ yucacl_idx ];
  ulong in_idx = fd_topo_find_tile_in_link( topo, yucacl, "bundle_yucacl", 0UL );
  FD_TEST( in_idx!=ULONG_MAX );
  ctx->yucacl_fseq = fd_fseq_join( fd_topo_obj_laddr( topo, yucacl->in_link_fseq_obj_id[ in_idx ] ) );
  FD_TEST( ctx->yucacl_fseq );
}

#endif /* HEADER_fd_src_disco_bundle_fd_bundle_tile_yucacl_h */
