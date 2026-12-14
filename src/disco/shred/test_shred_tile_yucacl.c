/* test_shred_tile_yucacl: the shred tile sends this validator's shreds
   to the builder's shred receivers a yucacl_shred frag names
   (fd_shred_tile_yucacl.c): the shreds of the slots it leads, and the
   retransmitted shreds of a slot its leader rotation follows within 4
   slots; nothing once the receivers are gone.  The receivers are fake:
   the frags the shred tile publishes to the net tile, addressed to
   them. */

#include "fd_shred_tile.c"

#include <stdlib.h>

#define SLOTS_PER_EPOCH (1000UL)
#define DEPTH           (128UL)

static fd_shred_ctx_t     ctx;
static uchar              epoch_msg[ FD_EPOCH_INFO_MAX_MSG_SZ ];
static fd_stake_weight_t  id_scratch[ MAX_STAKE_WEIGHTS ];
static fd_yucacl_shred_t  frag_mem[ 1 ] __attribute__((aligned(FD_CHUNK_ALIGN)));
static uchar              net_mem[ DEPTH*2048UL ] __attribute__((aligned(FD_CHUNK_ALIGN)));
static uchar              shred_mem[ FD_SHRED_MAX_SZ ] __attribute__((aligned(64)));

static fd_frag_meta_t *   mcache[ 2 ];
static ulong              seqs  [ 2 ];
static ulong              depths[ 2 ] = { DEPTH, DEPTH };
static int                reliable[ 2 ];
static ulong              net_read;
static fd_stem_context_t  stem[1];

/* The epoch: A (this validator) and B lead its slots */

static void
epoch( void ) {
  fd_epoch_info_msg_t * msg = fd_type_pun( epoch_msg );
  memset( msg, 0, sizeof(fd_epoch_info_msg_t) );
  msg->epoch           = 0UL;
  msg->start_slot      = 0UL;
  msg->slot_cnt        = SLOTS_PER_EPOCH;
  msg->staked_vote_cnt = 2UL;
  fd_vote_stake_weight_t * weights = fd_epoch_info_msg_stake_weights( msg );
  for( ulong i=0UL; i<2UL; i++ ) {
    memset( weights[ i ].vote_key.uc, (int)( 'A'+i ), sizeof(fd_pubkey_t) );
    memset( weights[ i ].id_key.uc,   (int)( 'A'+i ), sizeof(fd_pubkey_t) );
    weights[ i ].stake = 1000UL;
  }
  msg->staked_id_cnt = compute_id_weights_from_vote_weights( id_scratch, weights, msg->staked_vote_cnt );
  fd_memcpy( fd_epoch_info_msg_id_weights( msg ), id_scratch, msg->staked_id_cnt*sizeof(fd_stake_weight_t) );
  fd_stake_ci_epoch_msg_init( ctx.stake_ci, msg );
  fd_stake_ci_epoch_msg_fini( ctx.stake_ci );
}

static int
leads( ulong slot ) {
  fd_pubkey_t const * leader = fd_epoch_leaders_get( fd_stake_ci_get_lsched_for_slot( ctx.stake_ci, slot ), slot );
  return fd_memeq( leader, ctx.identity_key, sizeof(fd_pubkey_t) );
}

/* receivers delivers a yucacl_shred frag naming cnt receivers,
   10.0.0.8:8001.. */

static void
receivers( ulong cnt ) {
  frag_mem->cnt = cnt;
  for( ulong i=0UL; i<fd_ulong_min( cnt, FD_YUCACL_SHRED_SOCK_MAX ); i++ ) {
    frag_mem->sock[ i ] = (fd_ip4_port_t){ .addr = FD_IP4_ADDR( 10, 0, 0, 8 ), .port = fd_ushort_bswap( (ushort)( 8001UL+i ) ) };
  }
  during_frag( &ctx, 0UL, 0UL, 0UL, 0UL, sizeof(fd_yucacl_shred_t), 0UL );
  after_frag ( &ctx, 0UL, 0UL, 0UL, sizeof(fd_yucacl_shred_t), 0UL, 0UL, stem );
}

/* send_one sends a data shred of slot as the tile does, and returns how
   many receivers it reached, checking each packet */

static ulong
send_one( ulong slot,
          int   is_retransmit ) {
  fd_shred_t * shred = (fd_shred_t *)shred_mem;
  shred->variant = fd_shred_variant( FD_SHRED_TYPE_MERKLE_DATA, 2 );
  shred->slot    = slot;
  shred->idx     = (uint)slot;
  fd_shred_send_yucacl_shred( &ctx, stem, shred, is_retransmit, 0UL );

  ulong cnt = 0UL;
  for( ; net_read!=seqs[ NET_OUT_IDX ]; net_read++, cnt++ ) {
    fd_frag_meta_t const * meta = mcache[ NET_OUT_IDX ] + fd_mcache_line_idx( net_read, DEPTH );
    FD_TEST( meta->seq==net_read && meta->sz==sizeof(fd_ip4_udp_hdrs_t)+FD_SHRED_MIN_SZ );
    fd_ip4_udp_hdrs_t const * hdr = fd_chunk_to_laddr_const( (fd_wksp_t *)net_mem, meta->chunk );
    FD_TEST( hdr->ip4->daddr==FD_IP4_ADDR( 10, 0, 0, 8 ) && fd_ushort_bswap( hdr->udp->net_dport )==8001UL+cnt );
    FD_TEST( fd_disco_netmux_sig_proto( meta->sig )==DST_PROTO_OUTGOING );
    fd_shred_t const * sent = (fd_shred_t const *)( hdr+1 );
    FD_TEST( sent->slot==slot && sent->idx==(uint)slot );
  }
  return cnt;
}

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );

  memset( ctx.identity_key, 'A', sizeof(fd_pubkey_t) );
  void * stake_ci_mem = aligned_alloc( fd_stake_ci_align(), fd_ulong_align_up( fd_stake_ci_footprint(), fd_stake_ci_align() ) );
  FD_TEST( stake_ci_mem );
  ctx.stake_ci = fd_stake_ci_join( fd_stake_ci_new( stake_ci_mem, ctx.identity_key, 0x9b6d1f47a2c583e0UL ) );
  FD_TEST( ctx.stake_ci );
  epoch();

  for( ulong i=0UL; i<2UL; i++ ) {
    void * mem = aligned_alloc( fd_mcache_align(), fd_mcache_footprint( DEPTH, 0UL ) );
    FD_TEST( mem );
    mcache[ i ] = fd_mcache_join( fd_mcache_new( mem, DEPTH, 0UL, 0UL ) );
    FD_TEST( mcache[ i ] );
  }
  *stem = (fd_stem_context_t){ .mcaches = mcache, .seqs = seqs, .depths = depths, .out_reliable = reliable };
  ctx.net_out_mem    = (fd_wksp_t *)net_mem;
  ctx.net_out_chunk0 = 0UL;
  ctx.net_out_wmark  = ( sizeof(net_mem)-FD_NET_MTU )/FD_CHUNK_SZ;
  ctx.net_out_chunk  = 0UL;
  fd_ip4_udp_hdr_init( ctx.data_shred_net_hdr,   FD_SHRED_MIN_SZ, 0, 8003 );
  fd_ip4_udp_hdr_init( ctx.parity_shred_net_hdr, FD_SHRED_MAX_SZ, 0, 8003 );
  ctx.slot                    = ULONG_MAX;
  ctx.yucacl_leader_soon_slot = ULONG_MAX;
  ctx.in_kind[ 0 ]            = IN_KIND_YUCACL;
  ctx.in[ 0 ].mem             = (fd_wksp_t *)frag_mem;
  ctx.in[ 0 ].chunk0          = 0UL;
  ctx.in[ 0 ].wmark           = 0UL;

  /* Slots this validator leads, and not; the first slot of one of its
     rotations that a slot of B's precedes */
  ulong mine = ULONG_MAX, other = ULONG_MAX, rotation = ULONG_MAX;
  for( ulong s=2UL*FD_EPOCH_SLOTS_PER_ROTATION; s<SLOTS_PER_EPOCH; s+=FD_EPOCH_SLOTS_PER_ROTATION ) {
    if(  leads( s ) && !leads( s-1UL ) && rotation==ULONG_MAX ) rotation = s;
    if(  leads( s ) && mine ==ULONG_MAX ) mine  = s;
    if( !leads( s ) && other==ULONG_MAX ) other = s;
  }
  FD_TEST( mine!=ULONG_MAX && other!=ULONG_MAX && rotation!=ULONG_MAX );

  /* No receivers: nothing goes */
  FD_TEST( !send_one( mine, 0 ) );

  /* Two receivers: the shreds of a slot this validator leads reach
     both, those of a slot it does not lead, none */
  receivers( 2UL );
  FD_TEST( ctx.yucacl_dests_cnt==2UL );
  FD_TEST( send_one( mine,  0 )==2UL );
  FD_TEST( send_one( other, 0 )==0UL );

  /* Retransmitted shreds: those of the 4 slots before this validator's
     rotation reach them (twice: the memo of a slot answers again), and
     those of a slot whose next 4 slots start no rotation of its, none */
  for( ulong off=1UL; off<=4UL; off++ ) {
    FD_TEST( send_one( rotation-off, 1 )==2UL );
    FD_TEST( send_one( rotation-off, 1 )==2UL );
  }
  FD_TEST( !leads( rotation-4UL ) );
  FD_TEST( send_one( rotation-4UL-FD_EPOCH_SLOTS_PER_ROTATION, 1 )==0UL ); /* its next rotation is B's, at rotation-4 */

  /* Once this validator shreds its own slot, older retransmits stop */
  ctx.slot = rotation;
  FD_TEST( send_one( rotation-1UL, 1 )==0UL );
  ctx.slot = ULONG_MAX;

  /* An identity switch forgets the memo: to B, the rotation is not this
     validator's any more */
  memset( ctx.identity_key, 'B', sizeof(fd_pubkey_t) );
  ctx.yucacl_leader_soon_slot = ULONG_MAX;
  FD_TEST( send_one( rotation-1UL, 1 )==0UL );
  memset( ctx.identity_key, 'A', sizeof(fd_pubkey_t) );
  ctx.yucacl_leader_soon_slot = ULONG_MAX;

  /* A malformed frag is skipped: the receivers stay */
  receivers( FD_YUCACL_SHRED_SOCK_MAX+1UL );
  FD_TEST( ctx.skip_frag && ctx.yucacl_dests_cnt==2UL );
  FD_TEST( send_one( mine, 0 )==2UL );

  /* No receivers any more: nothing goes */
  receivers( 0UL );
  FD_TEST( !ctx.yucacl_dests_cnt );
  FD_TEST( !send_one( mine, 0 ) );
  FD_TEST( !send_one( rotation-1UL, 1 ) );

  free( fd_stake_ci_delete( fd_stake_ci_leave( ctx.stake_ci ) ) );
  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
