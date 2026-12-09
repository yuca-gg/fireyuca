/* yucacl part of the shred tile: while the yucacl tile has a live
   session with its block builder, this validator's shreds also go to
   the builder's shred receivers (yucacl_shred, see
   disco/yucacl/fd_yucacl.h).  Included once by fd_shred_tile.c after
   fd_shred_ctx_t; send_shred is defined later in that file. */

/* With yucacl disabled the shred tile keeps upstream's layout: its
   state is after every upstream field of fd_shred_ctx_t */

FD_STATIC_ASSERT( offsetof(fd_shred_ctx_t, yucacl_dests_cnt)>offsetof(fd_shred_ctx_t, bmtree_mem), yucacl_after_upstream_in_shred_ctx );
FD_STATIC_ASSERT( sizeof(fd_shred_ctx_t)==FD_ULONG_ALIGN_UP( offsetof(fd_shred_ctx_t, yucacl_upd)+sizeof(fd_yucacl_shred_t), alignof(fd_shred_ctx_t) ), yucacl_last_in_shred_ctx );

static inline void
send_shred( fd_shred_ctx_t                 * ctx,
            fd_stem_context_t              * stem,
            fd_shred_t const               * shred,
            fd_shred_dest_weighted_t const * dest,
            ulong                            tsorig );

/* fd_shred_yucacl_during_frag copies in a yucacl_shred frag; a
   malformed one is skipped. */

static inline void
fd_shred_yucacl_during_frag( fd_shred_ctx_t * ctx,
                             ulong            in_idx,
                             ulong            chunk,
                             ulong            sz ) {
  if( FD_UNLIKELY( chunk<ctx->in[ in_idx ].chunk0 || chunk>ctx->in[ in_idx ].wmark || sz!=sizeof(fd_yucacl_shred_t) ) ) {
    FD_LOG_WARNING(( "malformed yucacl_shred frag chunk=%lu sz=%lu range=[%lu,%lu]", chunk, sz, ctx->in[ in_idx ].chunk0, ctx->in[ in_idx ].wmark ));
    ctx->skip_frag = 1;
    return;
  }
  fd_memcpy( ctx->yucacl_upd, fd_chunk_to_laddr_const( ctx->in[ in_idx ].mem, chunk ), sizeof(fd_yucacl_shred_t) );
  if( FD_UNLIKELY( ctx->yucacl_upd->cnt>FD_YUCACL_SHRED_SOCK_MAX ) ) {
    FD_LOG_WARNING(( "malformed yucacl_shred frag: %lu receivers", ctx->yucacl_upd->cnt ));
    ctx->skip_frag = 1;
  }
}

/* fd_shred_yucacl_after_frag installs the builder's shred receivers. */

static inline void
fd_shred_yucacl_after_frag( fd_shred_ctx_t * ctx ) {
  ctx->yucacl_dests_cnt = ctx->yucacl_upd->cnt;
  for( ulong i=0UL; i<ctx->yucacl_dests_cnt; i++ ) {
    ctx->yucacl_dests[ i ] = (fd_shred_dest_weighted_t){ .ip4  = ctx->yucacl_upd->sock[ i ].addr,
                                                         .port = fd_ushort_bswap( ctx->yucacl_upd->sock[ i ].port ) };
  }
}

/* fd_shred_send_yucacl_shred sends a shred to the builder's shred
   receivers if this validator leads its slot (its own shreds), or, for
   a retransmitted shred, a leader rotation of this validator starts
   within the 4 slots after it, so the builder follows the leader's
   parent.  The latter is memoized per shred slot in yucacl_leader_soon
   (yucacl_leader_soon_slot ULONG_MAX: none), as it costs four leader
   schedule lookups. */

static inline void
fd_shred_send_yucacl_shred( fd_shred_ctx_t *    ctx,
                            fd_stem_context_t * stem,
                            fd_shred_t const *  shred,
                            int                 is_retransmit,
                            ulong               tsorig ) {
  if( FD_LIKELY( !ctx->yucacl_dests_cnt ) ) return;

  int should_send = 0;
  if( is_retransmit ) {
    /* No older retransmits once this validator shreds its own slot */
    if( FD_UNLIKELY( ctx->slot!=ULONG_MAX && shred->slot<ctx->slot ) ) return;

    if( FD_LIKELY( shred->slot==ctx->yucacl_leader_soon_slot ) ) {
      should_send = ctx->yucacl_leader_soon;
    } else {
      for( ulong off=1UL; off<5UL; off++ ) {
        ulong slot = shred->slot + off;
        fd_epoch_leaders_t const * lsched = fd_stake_ci_get_lsched_for_slot( ctx->stake_ci, slot );
        if( FD_LIKELY( !lsched || (slot-lsched->slot0)%FD_EPOCH_SLOTS_PER_ROTATION ) ) continue;
        fd_pubkey_t const * leader = fd_epoch_leaders_get( lsched, slot );
        if( FD_LIKELY( !leader || !fd_memeq( leader, ctx->identity_key, sizeof(fd_pubkey_t) ) ) ) continue;
        should_send = 1;
        break;
      }
      ctx->yucacl_leader_soon_slot = shred->slot;
      ctx->yucacl_leader_soon      = should_send;
    }
  } else {
    fd_epoch_leaders_t const * lsched = fd_stake_ci_get_lsched_for_slot( ctx->stake_ci, shred->slot );
    if( FD_UNLIKELY( !lsched ) ) return;
    fd_pubkey_t const * leader = fd_epoch_leaders_get( lsched, shred->slot );
    should_send = !!( leader && fd_memeq( leader, ctx->identity_key, sizeof(fd_pubkey_t) ) );
  }
  if( FD_UNLIKELY( !should_send ) ) return;

  for( ulong i=0UL; i<ctx->yucacl_dests_cnt; i++ ) send_shred( ctx, stem, shred, ctx->yucacl_dests+i, tsorig );
}
