/* test_yucacl_fanout: what the active session's config drives
   (fd_yucacl_fanout.c), published to in-process yucacl_gossip and
   yucacl_shred links: the builder's TPU advertised, kept through the
   5 s grace with no active session, then this validator's own again
   (at once while disabled); the
   gossip handoff (taken once gossip's fseq passes the advert, still
   pending once no session is active); the builder's shred receivers. */

#include "fd_yucacl_private.h"
#include "../../tango/mcache/fd_mcache.h"
#include "../../tango/dcache/fd_dcache.h"
#include <stdlib.h>

#define DEPTH (16UL)

static fd_yucacl_tile_t ctx[1];
static ulong            gossip_fseq;

static fd_frag_meta_t * mcache[ 2 ];
static ulong            seqs  [ 2 ];
static ulong            depths[ 2 ] = { DEPTH, DEPTH };
static int              reliable[ 2 ];
static ulong            read_seq[ 2 ];   /* the next frag each link's reader reads */
static fd_stem_context_t stem[1];

static uchar dcache_gossip[ (DEPTH+2UL)*FD_CHUNK_SZ ]                                   __attribute__((aligned(FD_CHUNK_ALIGN)));
static uchar dcache_shred [ (DEPTH+2UL)*(sizeof(fd_yucacl_shred_t)+FD_CHUNK_SZ) ] __attribute__((aligned(FD_CHUNK_ALIGN)));

static fd_yucacl_out_t
test_out( ulong idx,
          void * dcache,
          ulong  dcache_sz,
          ulong  mtu ) {
  void * mem = aligned_alloc( fd_mcache_align(), fd_mcache_footprint( DEPTH, 0UL ) );
  FD_TEST( mem );
  mcache[ idx ] = fd_mcache_join( fd_mcache_new( mem, DEPTH, 0UL, 0UL ) );
  FD_TEST( mcache[ idx ] );
  return (fd_yucacl_out_t){ .idx = idx, .mem = (fd_wksp_t *)dcache, .chunk0 = 0UL,
                            .wmark = ( dcache_sz-mtu )/FD_CHUNK_SZ, .chunk = 0UL };
}

/* next returns the next frag published to out, NULL if none */

static void const *
next( fd_yucacl_out_t const * out,
      ulong                   sz ) {
  ulong idx = out->idx;
  if( read_seq[ idx ]==seqs[ idx ] ) return NULL;
  fd_frag_meta_t const * meta = mcache[ idx ] + fd_mcache_line_idx( read_seq[ idx ], DEPTH );
  FD_TEST( meta->seq==read_seq[ idx ] && meta->sz==sz );
  read_seq[ idx ]++;
  return fd_chunk_to_laddr_const( out->mem, meta->chunk );
}

static void
sock( yuca_types_Socket * s,
      char const *        ip,
      uint                port ) {
  fd_cstr_ncpy( s->ip, ip, sizeof(s->ip) );
  s->port = port;
}

static yuca_types_YucaConfig
config( uint tpu_port ) {
  yuca_types_YucaConfig cfg = yuca_types_YucaConfig_init_zero;
  cfg.has_tpu_sock     = 1;
  cfg.has_tpu_fwd_sock = 1;
  sock( &cfg.tpu_sock,     "10.0.0.7", tpu_port     );
  sock( &cfg.tpu_fwd_sock, "10.0.0.7", tpu_port+1U  );
  cfg.shred_socks_count = 6;
  sock( &cfg.shred_socks[ 0 ], "10.0.0.8",        8001U );
  sock( &cfg.shred_socks[ 1 ], "10.0.0.8",        8001U ); /* a duplicate */
  sock( &cfg.shred_socks[ 2 ], "builder",         8002U ); /* not an address */
  sock( &cfg.shred_socks[ 3 ], "239.1.2.3",       8004U ); /* multicast */
  sock( &cfg.shred_socks[ 4 ], "255.255.255.255", 8005U ); /* broadcast */
  sock( &cfg.shred_socks[ 5 ], "10.0.0.9",        8003U );
  return cfg;
}

static fd_ip4_port_t
ip4_port( uchar a, uchar b, uchar c, uchar d, ushort port ) {
  return (fd_ip4_port_t){ .addr = FD_IP4_ADDR( a, b, c, d ), .port = fd_ushort_bswap( port ) };
}

static void
check_advert( fd_yucacl_gossip_t const * msg,
              ushort                     tpu_port ) {
  FD_TEST( msg );
  FD_TEST( msg->tpu.l    ==ip4_port( 10, 0, 0, 7, tpu_port       ).l );
  FD_TEST( msg->tpu_fwd.l==ip4_port( 10, 0, 0, 7, tpu_port+1     ).l );
}

static void
check_shred( fd_yucacl_shred_t const * msg,
             ulong                     cnt ) {
  FD_TEST( msg && msg->cnt==cnt && ctx->shred_cnt==cnt );
  if( cnt ) {
    FD_TEST( msg->sock[ 0 ].l==ip4_port( 10, 0, 0, 8, 8001 ).l );
    FD_TEST( msg->sock[ 1 ].l==ip4_port( 10, 0, 0, 9, 8003 ).l );
  }
}

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );

  memset( ctx, 0, sizeof(fd_yucacl_tile_t) );
  ctx->enabled     = 1;
  ctx->gossip_out  = test_out( 0UL, dcache_gossip, sizeof(dcache_gossip), sizeof(fd_yucacl_gossip_t) );
  ctx->shred_out   = test_out( 1UL, dcache_shred,  sizeof(dcache_shred),  sizeof(fd_yucacl_shred_t)  );
  gossip_fseq      = ULONG_MAX; /* the boot value */
  ctx->gossip_fseq = &gossip_fseq;
  *stem = (fd_stem_context_t){ .mcaches = mcache, .seqs = seqs, .depths = depths, .out_reliable = reliable };

  fd_yucacl_out_t const * g = &ctx->gossip_out;
  fd_yucacl_out_t const * s = &ctx->shred_out;
  long now = (long)1.7e18;

  /* Before any session: this validator's TPU, no receivers, nothing
     published */
  FD_TEST( !fd_yucacl_fanout( ctx, NULL, now, stem ) );
  FD_TEST( fd_yucacl_tpu_advert( ctx )==FD_YUCACL_ADVERT_OWN );
  FD_TEST( !next( g, sizeof(fd_yucacl_gossip_t) ) && !next( s, sizeof(fd_yucacl_shred_t) ) );

  /* A live session's config: the builder's TPU and its two distinct
     valid receivers, published once */
  yuca_types_YucaConfig cfg = config( 9001U );
  FD_TEST( fd_yucacl_fanout( ctx, &cfg, now, stem ) );
  check_advert( next( g, sizeof(fd_yucacl_gossip_t) ), 9001 );
  check_shred ( next( s, sizeof(fd_yucacl_shred_t)  ), 2UL  );
  FD_TEST( !fd_yucacl_fanout( ctx, &cfg, now, stem ) );
  FD_TEST( !next( g, sizeof(fd_yucacl_gossip_t) ) && !next( s, sizeof(fd_yucacl_shred_t) ) );
  FD_TEST( fd_yucacl_fanout_deadline( ctx )==LONG_MAX );

  /* The handoff: pending until gossip's fseq passes the advert */
  FD_TEST( fd_yucacl_tpu_advert( ctx )==FD_YUCACL_ADVERT_PENDING );
  gossip_fseq = 0UL;
  FD_TEST( fd_yucacl_tpu_advert( ctx )==FD_YUCACL_ADVERT_PENDING );
  gossip_fseq = 1UL;
  FD_TEST( fd_yucacl_tpu_advert( ctx )==FD_YUCACL_ADVERT_BUILDER );

  /* The builder's TPU moves: advertised again, pending again */
  cfg = config( 9101U );
  FD_TEST( fd_yucacl_fanout( ctx, &cfg, now, stem ) );
  check_advert( next( g, sizeof(fd_yucacl_gossip_t) ), 9101 );
  FD_TEST( !next( s, sizeof(fd_yucacl_shred_t) ) );
  FD_TEST( fd_yucacl_tpu_advert( ctx )==FD_YUCACL_ADVERT_PENDING );

  /* An invalid or incomplete TPU from the session the advert came from
     keeps it: a base port with no room for the QUIC port, a multicast
     or broadcast address, no forwards socket */
  yuca_types_YucaConfig keep = cfg;
  cfg = config( USHORT_MAX-6U );
  FD_TEST( !fd_yucacl_fanout( ctx, &cfg, now, stem ) );
  cfg = config( 9201U );
  sock( &cfg.tpu_sock, "224.0.0.1", 9201U );
  FD_TEST( !fd_yucacl_fanout( ctx, &cfg, now, stem ) );
  cfg = config( 9201U );
  sock( &cfg.tpu_fwd_sock, "255.255.255.255", 9202U );
  FD_TEST( !fd_yucacl_fanout( ctx, &cfg, now, stem ) );
  cfg = config( 9201U );
  cfg.has_tpu_fwd_sock = 0;
  FD_TEST( !fd_yucacl_fanout( ctx, &cfg, now, stem ) );
  FD_TEST( ctx->adv_tpu.l==ip4_port( 10, 0, 0, 7, 9101 ).l && fd_yucacl_fanout_deadline( ctx )==LONG_MAX );

  /* From another session it is no builder to advertise: the grace
     starts, and the session the advert came from stops it */
  yuca_types_YucaConfig bad = config( 0U );
  FD_TEST( !fd_yucacl_fanout( ctx, &bad, now, stem ) );
  FD_TEST( ctx->adv_tpu.l==ip4_port( 10, 0, 0, 7, 9101 ).l && fd_yucacl_fanout_deadline( ctx )==now+FD_YUCACL_TPU_GRACE_NS );
  cfg = keep;
  FD_TEST( !fd_yucacl_fanout( ctx, &cfg, now, stem ) );
  FD_TEST( fd_yucacl_fanout_deadline( ctx )==LONG_MAX );

  /* The session ends before gossip took the advert: the receivers go at
     once, the TPU stays through the grace, and the handoff stays
     pending (a session that comes back waits for gossip as before) */
  long end = now;
  FD_TEST( fd_yucacl_fanout( ctx, NULL, end, stem ) );
  check_shred( next( s, sizeof(fd_yucacl_shred_t) ), 0UL );
  FD_TEST( !next( g, sizeof(fd_yucacl_gossip_t) ) );
  FD_TEST( fd_yucacl_fanout_deadline( ctx )==end+FD_YUCACL_TPU_GRACE_NS );
  FD_TEST( fd_yucacl_tpu_advert( ctx )==FD_YUCACL_ADVERT_PENDING );
  FD_TEST( !fd_yucacl_fanout( ctx, NULL, end+FD_YUCACL_TPU_GRACE_NS-1L, stem ) );
  FD_TEST( !next( g, sizeof(fd_yucacl_gossip_t) ) );

  /* A session live again within the grace, with the same TPU: the
     advert does not flip, the grace stops, the receivers come back,
     and gossip takes the advert */
  FD_TEST( fd_yucacl_fanout( ctx, &cfg, end+FD_YUCACL_TPU_GRACE_NS-1L, stem ) );
  FD_TEST( !next( g, sizeof(fd_yucacl_gossip_t) ) );
  check_shred( next( s, sizeof(fd_yucacl_shred_t) ), 2UL );
  FD_TEST( fd_yucacl_fanout_deadline( ctx )==LONG_MAX );
  FD_TEST( fd_yucacl_tpu_advert( ctx )==FD_YUCACL_ADVERT_PENDING );
  gossip_fseq = 2UL;
  FD_TEST( fd_yucacl_tpu_advert( ctx )==FD_YUCACL_ADVERT_BUILDER );

  /* The session ends again: 5 s later, and not before, gossip goes back
     to this validator's own TPU */
  end = now+(long)60e9;
  FD_TEST( fd_yucacl_fanout( ctx, NULL, end, stem ) );
  check_shred( next( s, sizeof(fd_yucacl_shred_t) ), 0UL );
  FD_TEST( !fd_yucacl_fanout( ctx, NULL, end+FD_YUCACL_TPU_GRACE_NS-1L, stem ) );
  FD_TEST( !next( g, sizeof(fd_yucacl_gossip_t) ) && !ctx->metrics.tpu_grace_expired );
  FD_TEST( fd_yucacl_tpu_advert( ctx )==FD_YUCACL_ADVERT_BUILDER );
  FD_TEST( fd_yucacl_fanout( ctx, NULL, end+FD_YUCACL_TPU_GRACE_NS, stem ) );
  fd_yucacl_gossip_t const * own = next( g, sizeof(fd_yucacl_gossip_t) );
  FD_TEST( own && !own->tpu.l && !own->tpu_fwd.l );
  FD_TEST( ctx->metrics.tpu_grace_expired==1UL );
  FD_TEST( fd_yucacl_tpu_advert( ctx )==FD_YUCACL_ADVERT_OWN );
  FD_TEST( fd_yucacl_fanout_deadline( ctx )==LONG_MAX );
  FD_TEST( !fd_yucacl_fanout( ctx, NULL, end+(long)60e9, stem ) );

  /* While this validator's TPU is advertised, an invalid TPU leaves it */
  bad = config( 0U );
  bad.shred_socks_count = 0;
  FD_TEST( !fd_yucacl_fanout( ctx, &bad, end, stem ) );
  FD_TEST( fd_yucacl_tpu_advert( ctx )==FD_YUCACL_ADVERT_OWN );
  FD_TEST( !next( g, sizeof(fd_yucacl_gossip_t) ) && !next( s, sizeof(fd_yucacl_shred_t) ) );

  /* set-yucacl --disable: no session active, this validator's own TPU
     at once, without the grace, not counted as the grace expiring */
  cfg = config( 9301U );
  FD_TEST( fd_yucacl_fanout( ctx, &cfg, end, stem ) );
  check_advert( next( g, sizeof(fd_yucacl_gossip_t) ), 9301 );
  check_shred ( next( s, sizeof(fd_yucacl_shred_t)  ), 2UL  );
  ctx->enabled = 0;
  FD_TEST( fd_yucacl_fanout( ctx, NULL, end, stem ) );
  own = next( g, sizeof(fd_yucacl_gossip_t) );
  FD_TEST( own && !own->tpu.l && !own->tpu_fwd.l );
  check_shred( next( s, sizeof(fd_yucacl_shred_t) ), 0UL );
  FD_TEST( fd_yucacl_tpu_advert( ctx )==FD_YUCACL_ADVERT_OWN && fd_yucacl_fanout_deadline( ctx )==LONG_MAX );
  FD_TEST( ctx->metrics.tpu_grace_expired==1UL );
  FD_TEST( !fd_yucacl_fanout( ctx, NULL, end+1L, stem ) );

  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
