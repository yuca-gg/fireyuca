/* test_gossip_tile_yucacl: the gossip tile announces the Yuca
   Firedancer client id from its own unprivileged_init, in a ContactInfo
   the keyguard signs for the gossip role.  It takes the yucacl_gossip
   frags (fd_gossip_tile_yucacl.h): the builder's TPU advertised as
   this validator's, its QUIC ports at +6, the rest of the ContactInfo
   (the Alpenglow votes' socket included) and the client id unchanged;
   then the TPU this validator advertised at boot again. */

#include "fd_gossip_tile.c"
#include "../../disco/keyguard/fd_keyguard.h"

#include <stdlib.h>

static fd_gossip_tile_ctx_t ctx;

static fd_yucacl_gossip_t frag_mem[ 1 ] __attribute__((aligned(FD_CHUNK_ALIGN)));

static void
test_sign_fn( void *        sign_ctx  FD_PARAM_UNUSED,
              uchar const * data      FD_PARAM_UNUSED,
              ulong         sz        FD_PARAM_UNUSED,
              int           sign_type FD_PARAM_UNUSED ) {}

/* advertise delivers a yucacl_gossip frag of the given TPU and TPU
   forwards (all zero: this validator's) */

static void
advertise( uint   addr,
           ushort tpu_port,
           ushort fwd_port ) {
  frag_mem->tpu     = (fd_ip4_port_t){ .addr = addr, .port = fd_ushort_bswap( tpu_port ) };
  frag_mem->tpu_fwd = (fd_ip4_port_t){ .addr = addr, .port = fd_ushort_bswap( fwd_port ) };
  FD_TEST( !returnable_frag( &ctx, 0UL, 0UL, 0UL, 0UL, sizeof(fd_yucacl_gossip_t), 0UL, 0UL, 0UL, NULL ) );
}

static void
check_socket( fd_gossip_contact_info_t const * ci,
              ulong                            tag,
              uint                             addr,
              ushort                           port ) {
  FD_TEST( !ci->sockets[ tag ].is_ipv6 && ci->sockets[ tag ].ip4==addr && ci->sockets[ tag ].port==fd_ushort_bswap( port ) );
}

/* test_own_contact_info: a gossip tile from its own unprivileged_init,
   on a topology with its sign input and its outputs, announces client
   id 17 (FireYuca), and the ContactInfo it asks the sign tile to
   sign, serialized as fd_gossip does, passes the keyguard for the
   gossip role. */

static void
test_own_contact_info( void ) {
  ulong  part_max = 64UL;
  ulong  data_max = 256UL<<20;
  void * mem      = aligned_alloc( FD_SHMEM_NORMAL_PAGE_SZ, fd_ulong_align_up( fd_wksp_footprint( part_max, data_max ), FD_SHMEM_NORMAL_PAGE_SZ ) );
  FD_TEST( mem );
  fd_wksp_t * wksp = fd_wksp_join( fd_wksp_new( mem, "gossip_yucacl", 1U, part_max, data_max ) );
  FD_TEST( wksp );

  static fd_topo_t topo[1];
  memset( topo, 0, sizeof(fd_topo_t) );
  topo->workspaces[ 0 ].wksp = wksp;
  fd_topo_tile_t * tile = topo->tiles;
  tile->gossip.max_entries            = 256UL;
  tile->gossip.expected_shred_version = 42;
  tile->gossip.ports.gossip           = 8001;

  void * scratch = fd_wksp_alloc_laddr( wksp, scratch_align(), scratch_footprint( tile ), 1UL );
  FD_TEST( scratch );
  fd_memset( scratch, 0, scratch_footprint( tile ) );
  topo->objs[ 0 ].offset = fd_wksp_gaddr( wksp, scratch );

  /* What privileged_init sets: the identity, the address */
  fd_gossip_tile_ctx_t * tctx = scratch;
  memset( tctx->identity_key, 0x11, sizeof(fd_pubkey_t) );
  tctx->gossip_ip_addr = FD_IP4_ADDR( 192, 168, 1, 2 );

  void * keyswitch = fd_wksp_alloc_laddr( wksp, fd_keyswitch_align(), fd_keyswitch_footprint(), 1UL );
  FD_TEST( fd_keyswitch_new( keyswitch, FD_KEYSWITCH_STATE_UNLOCKED ) );
  topo->objs[ 1 ].id        = 1UL;
  topo->objs[ 1 ].offset    = fd_wksp_gaddr( wksp, keyswitch );
  tile->id_keyswitch_obj_id = 1UL;

  /* The sign input, then the outputs: no output has a dcache, as
     nothing is published */
  char const * names[ 6 ] = { "sign_gossip", "gossip_net", "gossip_sign", "gossip_ciaddr", "gossip_misc", "gossip_gossvf" };
  for( ulong i=0UL; i<6UL; i++ ) {
    fd_topo_link_t * link = topo->links+i;
    fd_cstr_ncpy( link->name, names[ i ], sizeof(link->name) );
    link->depth = FD_GOSSIP_SIGN_PEND_MAX;
    if( !i ) {
      ulong  data_sz = fd_dcache_req_data_sz( 64UL, link->depth, 1UL, 1 );
      void * dmem    = fd_wksp_alloc_laddr( wksp, fd_dcache_align(), fd_dcache_footprint( data_sz, 0UL ), 1UL );
      link->mtu           = 64UL;
      link->dcache        = fd_dcache_join( fd_dcache_new( dmem, data_sz, 0UL ) );
      link->dcache_obj_id = 2UL;
      topo->objs[ 2 ].id  = 2UL;
      FD_TEST( link->dcache );
      tile->in_link_id[ 0 ] = 0UL;
    } else {
      tile->out_link_id[ i-1UL ] = i;
    }
  }
  topo->link_cnt = 6UL;
  tile->in_cnt   = 1UL;
  tile->out_cnt  = 5UL;

  unprivileged_init( topo, tile );
  fd_gossip_contact_info_t const * ci = fd_gossip_my_contact_info( tctx->gossip );
  FD_TEST( tctx->my_contact_info->version.client==FD_GOSSIP_CONTACT_INFO_CLIENT_FIREYUCA );
  FD_TEST( ci->version.client==FD_GOSSIP_CONTACT_INFO_CLIENT_FIREYUCA );
  FD_TEST( ci->version.feature_set==FD_FEATURE_SET_ID && ci->shred_version==42 );

  fd_gossip_value_t value[1];
  memset( value, 0, sizeof(value) );
  value->tag           = FD_GOSSIP_VALUE_CONTACT_INFO;
  value->wallclock     = (ulong)FD_NANOSEC_TO_MILLI( fd_log_wallclock() );
  *value->contact_info = *ci;
  memcpy( value->origin, tctx->identity_key, 32UL );
  uchar buf[ FD_GOSSIP_VALUE_MAX_SZ ];
  long  sz = fd_gossip_value_serialize( value, buf, sizeof(buf) );
  FD_TEST( sz>64L );

  fd_keyguard_authority_t authority;
  memset( &authority, 0, sizeof(authority) );
  memcpy( authority.identity_pubkey, tctx->identity_key, 32UL );
  FD_TEST( fd_keyguard_payload_authorize( &authority, buf+64UL, (ulong)sz-64UL, FD_KEYGUARD_ROLE_GOSSIP, FD_KEYGUARD_SIGN_TYPE_ED25519 ) );

  fd_wksp_delete( fd_wksp_leave( wksp ) );
  free( mem );
}

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );

  static uchar metrics_mem[ FD_METRICS_FOOTPRINT( 1UL ) ] __attribute__((aligned(FD_METRICS_ALIGN)));
  fd_metrics_register( fd_metrics_join( fd_metrics_new( metrics_mem, 1UL ) ) );

  test_own_contact_info();

  fd_clock_tile_init( ctx.clock );
  memset( ctx.identity_key, 0x11, sizeof(fd_pubkey_t) );

  /* What gossip advertises at boot: TPU 8003, its QUIC 8009, votes on
     the same ports, gossip 8001, the Alpenglow votes (votor's QUIC)
     8004 */
  uint own = FD_IP4_ADDR( 192, 168, 1, 2 );
  ctx.my_contact_info->shred_version  = 42;
  ctx.my_contact_info->version.client = FD_GOSSIP_CONTACT_INFO_CLIENT_FIREYUCA;
  ctx.my_contact_info->sockets[ FD_GOSSIP_CONTACT_INFO_SOCKET_GOSSIP              ] = (fd_gossip_socket_t){ .ip4 = own, .port = fd_ushort_bswap( 8001 ) };
  ctx.my_contact_info->sockets[ FD_GOSSIP_CONTACT_INFO_SOCKET_TPU                 ] = (fd_gossip_socket_t){ .ip4 = own, .port = fd_ushort_bswap( 8003 ) };
  ctx.my_contact_info->sockets[ FD_GOSSIP_CONTACT_INFO_SOCKET_TPU_FORWARDS        ] = (fd_gossip_socket_t){ .ip4 = own, .port = fd_ushort_bswap( 8003 ) };
  ctx.my_contact_info->sockets[ FD_GOSSIP_CONTACT_INFO_SOCKET_TPU_QUIC            ] = (fd_gossip_socket_t){ .ip4 = own, .port = fd_ushort_bswap( 8009 ) };
  ctx.my_contact_info->sockets[ FD_GOSSIP_CONTACT_INFO_SOCKET_TPU_FORWARDS_QUIC   ] = (fd_gossip_socket_t){ .ip4 = own, .port = fd_ushort_bswap( 8009 ) };
  ctx.my_contact_info->sockets[ FD_GOSSIP_CONTACT_INFO_SOCKET_TPU_VOTE            ] = (fd_gossip_socket_t){ .ip4 = own, .port = fd_ushort_bswap( 8003 ) };
  ctx.my_contact_info->sockets[ FD_GOSSIP_CONTACT_INFO_SOCKET_TPU_VOTE_QUIC       ] = (fd_gossip_socket_t){ .ip4 = own, .port = fd_ushort_bswap( 8009 ) };
  ctx.my_contact_info->sockets[ FD_GOSSIP_CONTACT_INFO_SOCKET_ALPENGLOW           ] = (fd_gossip_socket_t){ .ip4 = own, .port = fd_ushort_bswap( 8004 ) };
  fd_gossip_contact_info_t boot = *ctx.my_contact_info;

  ulong  max_values = 256UL;
  void * mem        = aligned_alloc( fd_gossip_align(), fd_gossip_footprint( max_values, 1UL ) );
  FD_TEST( mem );
  uchar         ping_seed[ 32 ] = {0};
  fd_ip4_port_t entrypoint[1]   = {0};
  ctx.gossip = fd_gossip_join( fd_gossip_new( mem, fd_rng_join( fd_rng_new( ctx.rng, 0U, 0UL ) ), ping_seed, max_values, 1UL, entrypoint,
                                              ctx.identity_key->uc, ctx.my_contact_info, fd_clock_tile_now( ctx.clock ),
                                              gossip_send_fn,                &ctx,
                                              test_sign_fn,                  NULL,
                                              gossip_ping_tracker_change_fn, &ctx,
                                              gossip_activity_update_fn,     &ctx,
                                              ctx.update_out, ctx.net_out ) );
  FD_TEST( ctx.gossip );

  ctx.in[ 0 ] = (fd_gossip_in_ctx_t){ .kind = IN_KIND_YUCACL_GOSSIP, .mem = (fd_wksp_t *)frag_mem, .mtu = sizeof(fd_yucacl_gossip_t) };

  fd_gossip_contact_info_t const * ci = fd_gossip_my_contact_info( ctx.gossip );
  FD_TEST( fd_gossip_contact_info_eq( ci, &boot ) );

  /* The builder's TPU: TPU and forwards at the base ports, their QUIC
     ports at +6; the votes, gossip, shred version, client id as at boot */
  uint builder = FD_IP4_ADDR( 10, 0, 0, 7 );
  advertise( builder, 9001, 9002 );
  check_socket( ci, FD_GOSSIP_CONTACT_INFO_SOCKET_TPU,               builder, 9001 );
  check_socket( ci, FD_GOSSIP_CONTACT_INFO_SOCKET_TPU_FORWARDS,      builder, 9002 );
  check_socket( ci, FD_GOSSIP_CONTACT_INFO_SOCKET_TPU_QUIC,          builder, 9007 );
  check_socket( ci, FD_GOSSIP_CONTACT_INFO_SOCKET_TPU_FORWARDS_QUIC, builder, 9008 );
  check_socket( ci, FD_GOSSIP_CONTACT_INFO_SOCKET_TPU_VOTE,          own,     8003 );
  check_socket( ci, FD_GOSSIP_CONTACT_INFO_SOCKET_TPU_VOTE_QUIC,     own,     8009 );
  check_socket( ci, FD_GOSSIP_CONTACT_INFO_SOCKET_GOSSIP,            own,     8001 );
  check_socket( ci, FD_GOSSIP_CONTACT_INFO_SOCKET_ALPENGLOW,         own,     8004 );
  FD_TEST( ci->shred_version==42 && ci->version.client==FD_GOSSIP_CONTACT_INFO_CLIENT_FIREYUCA && ci->outset==boot.outset );

  /* A base port with no room for its QUIC port is ignored */
  advertise( builder, USHORT_MAX-5, 9002 );
  check_socket( ci, FD_GOSSIP_CONTACT_INFO_SOCKET_TPU,       builder, 9001 );
  check_socket( ci, FD_GOSSIP_CONTACT_INFO_SOCKET_ALPENGLOW, own,     8004 );

  /* All zero: the TPU this validator advertised at boot again */
  advertise( 0U, 0, 0 );
  FD_TEST( fd_gossip_contact_info_eq( ci, &boot ) );
  check_socket( ci, FD_GOSSIP_CONTACT_INFO_SOCKET_ALPENGLOW, own, 8004 );

  free( mem );
  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
