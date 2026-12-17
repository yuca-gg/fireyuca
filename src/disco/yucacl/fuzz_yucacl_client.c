/* fuzz_yucacl_client: arbitrary bytes as what the builders send, into
   the yucacl client as built (fd_yucacl_client.c and the batch, bundle,
   results and fanout code it calls), with the sign tile replaced by a
   signer that aborts on what the sign tile would refuse.

   The first input byte picks the mode:

   - even: direct.  A config byte, then a sequence of messages, each a
     2 byte little endian word (its low 2 bits the call, the rest the
     length) then its bytes, handed to the session's gRPC rx callback
     as if they came whole on that call: GetAuthChallenge,
     GetBuilderConfig, the scheduler stream, a ForwardBundles stream.
     The session is live, and active unless the config byte says the
     block engine reported no block builder with the bundle tile there,
     so batches reach the checks behind the session gate.

   - odd: HTTP/2.  The rest is a program of ops on two sessions, each
     on a socketpair whose other end plays the builder: bytes the
     builder writes (then the sessions step), the clock moving, a leader
     state from pack (its slot opened in client mode or not, in the
     tile's ownership generation or not), a result from pack, execle or
     motor, the tile's after_credit (the block engine's first block
     builder report, fanout, the block's owner with pack acknowledging,
     the drain to verify), a Jito bundle from the bundle tile,
     set-identity.  The config byte says whether the bundle tile is
     there, and whether the block engine reported a block builder
     before.

   A crash, a sanitizer report, an FD_TEST or an FD_LOG_ERR/CRIT is a
   finding: a builder must never take the validator down. */

#if !FD_HAS_HOSTED
#error "This target requires FD_HAS_HOSTED"
#endif

#define _GNU_SOURCE
#include "../keyguard/fd_keyguard.h"
#include "../keyguard/fd_keyguard_client.h"

/* fuzz_sign is the sign tile: it aborts the validator on a payload it
   does not sign for this role */

static void
fuzz_sign( fd_keyguard_client_t * kg,
           uchar *                sig,
           uchar const *          data,
           ulong                  sz,
           int                    sign_type ) {
  (void)kg;
  fd_keyguard_authority_t authority = {0};
  FD_TEST( fd_keyguard_payload_authorize( &authority, data, sz, FD_KEYGUARD_ROLE_YUCACL, sign_type ) );
  fd_memset( sig, 0x5a, 64UL );
}

#define fd_keyguard_client_sign fuzz_sign
#include "fd_yucacl_client.c"
#undef fd_keyguard_client_sign

#include "../../tango/mcache/fd_mcache.h"
#include "../../tango/dcache/fd_dcache.h"
#include <stdlib.h>

static long fuzz_now;

long
fd_yucacl_now( fd_yucacl_tile_t const * ctx ) {
  (void)ctx;
  return fuzz_now;
}

#define VERIFY_DEPTH (128UL)

static fd_yucacl_tile_t * ctx;
static void *             grpc_mem[ FD_YUCACL_SESSION_MAX ];
static int                peer    [ FD_YUCACL_SESSION_MAX ]; /* the builder's end, -1 if none */
static fd_keyswitch_t *   ks;
static ulong              blk_status;
static ulong              blk_gen;
static fd_frag_meta_t *   verify_mcache;
static uchar *            verify_base;
static ulong              verify_seq;
static ulong              verify_depth = VERIFY_DEPTH;
static int                verify_reliable;
static fd_stem_context_t  vstem[1];
static fd_yucacl_fee_t    fee[1];  /* the block engine's builder report */
static uchar const        fee_pubkey[ 32 ] = { 7 };

int
LLVMFuzzerInitialize( int  *   argc,
                      char *** argv ) {
  putenv( "FD_LOG_BACKTRACE=0" );
  setenv( "FD_LOG_PATH", "", 0 );
  fd_boot( argc, argv );
  (void)atexit( fd_halt );
  fd_log_level_stderr_set( 4 ); /* the builder's garbage is warned about */

  ctx = aligned_alloc( alignof(fd_yucacl_tile_t), fd_ulong_align_up( sizeof(fd_yucacl_tile_t), alignof(fd_yucacl_tile_t) ) );
  FD_TEST( ctx );
  memset( ctx, 0, sizeof(fd_yucacl_tile_t) );
  for( ulong i=0UL; i<FD_YUCACL_SESSION_MAX; i++ ) {
    grpc_mem[ i ] = aligned_alloc( fd_grpc_client_align(), fd_ulong_align_up( fd_grpc_client_footprint( FD_YUCACL_BUF_MAX ), fd_grpc_client_align() ) );
    FD_TEST( grpc_mem[ i ] );
  }
  ks = fd_keyswitch_join( fd_keyswitch_new( aligned_alloc( fd_keyswitch_align(), fd_keyswitch_footprint() ), FD_KEYSWITCH_STATE_UNLOCKED ) );
  FD_TEST( ks );

  verify_mcache = fd_mcache_join( fd_mcache_new( aligned_alloc( fd_mcache_align(), fd_mcache_footprint( VERIFY_DEPTH, 0UL ) ), VERIFY_DEPTH, 0UL, 0UL ) );
  ulong data_sz = fd_dcache_req_data_sz( FD_TPU_PARSED_MTU, VERIFY_DEPTH, FD_YUCACL_DRAIN_MAX, 1 );
  verify_base   = aligned_alloc( fd_dcache_align(), fd_ulong_align_up( fd_dcache_footprint( data_sz, 0UL ), fd_dcache_align() ) );
  FD_TEST( verify_mcache && verify_base && fd_dcache_join( fd_dcache_new( verify_base, data_sz, 0UL ) ) );
  *vstem = (fd_stem_context_t){ .mcaches = &verify_mcache, .seqs = &verify_seq, .depths = &verify_depth, .out_reliable = &verify_reliable };
  return 0;
}

/* ctx_new sets the client up as the tile does: session_cnt builders,
   bundle_stream_cnt ForwardBundles streams each, the block with pack
   (the status word and the generation as the topology creates them),
   the block engine's builder report (reported or not yet, or none
   without the bundle tile), no gossip or shred link.  The bundles and the batches waiting, and the payloads of the
   transactions waiting, need no clearing: none wait. */

static void
ctx_new( ulong session_cnt,
         ulong bundle_stream_cnt,
         int   reported,
         int   bundle_tile ) {
  memset( ctx,                0, offsetof( fd_yucacl_tile_t, bundle_queue ) );
  memset( &ctx->bundle_head,  0, offsetof( fd_yucacl_tile_t, txn_data )-offsetof( fd_yucacl_tile_t, bundle_head ) );
  memset( &ctx->slot_rx,      0, offsetof( fd_yucacl_tile_t, pending )-offsetof( fd_yucacl_tile_t, slot_rx ) );
  memset( &ctx->pending_head, 0, sizeof(fd_yucacl_tile_t)-offsetof( fd_yucacl_tile_t, pending_head ) );
  ctx->enabled           = 1;
  memset( fee, 0, sizeof(fee) );
  if( reported ) fd_yucacl_fee_write( fee, fee_pubkey, 8UL, fuzz_now+(long)300e9 );
  ctx->fee               = bundle_tile ? fee : NULL;
  fd_yucacl_client_init( ctx );
  ctx->session_cnt       = session_cnt;
  ctx->bundle_stream_cnt = bundle_stream_cnt;
  ctx->bundle_in_idx     = ULONG_MAX;
  ctx->active_idx        = ULONG_MAX;
  ctx->last_active_idx   = ULONG_MAX;
  ctx->leader_state      = (fd_yucacl_leader_state_t){ .slot = ULONG_MAX };
  ctx->keyswitch         = ks;
  ctx->gossip_out        = (fd_yucacl_out_t){ .idx = ULONG_MAX };
  ctx->shred_out         = (fd_yucacl_out_t){ .idx = ULONG_MAX };
  fd_memset( ctx->identity, 0x11, 32UL );
  fd_base58_encode_32( ctx->identity, NULL, ctx->identity_b58 );
  FD_TEST( fd_rng_join( fd_rng_new( ctx->rng, 42U, 0UL ) ) );
  fd_keyswitch_state( ks, FD_KEYSWITCH_STATE_UNLOCKED );

  uchar * dcache = fd_dcache_join( verify_base );
  ulong   chunk0 = fd_dcache_compact_chunk0( verify_base, dcache );
  ctx->verify_out = (fd_yucacl_out_t){ .idx = 0UL, .mem = (fd_wksp_t *)verify_base, .chunk0 = chunk0, .chunk = chunk0,
                                       .wmark = fd_dcache_compact_wmark( verify_base, dcache, FD_TPU_PARSED_MTU ) };
  blk_status  = ULONG_MAX;
  blk_gen     = ULONG_MAX;
  ctx->status = &blk_status;
  ctx->gen    = &blk_gen;

  for( ulong i=0UL; i<session_cnt; i++ ) {
    fd_yucacl_session_t * sess = &ctx->session[ i ];
    sess->tile         = ctx;
    sess->idx          = i;
    sess->tcp_sock     = -1;
    sess->reset_reason = -1;
    sess->builder_ip4  = FD_IP4_ADDR( 127, 0, 0, 1 );
    sess->builder_port = fd_ushort_bswap( (ushort)( 9000U+i ) );
    sess->grpc_client  = fd_grpc_client_new( grpc_mem[ i ], &fd_yucacl_grpc_callbacks, sess->grpc_metrics, sess, FD_YUCACL_BUF_MAX, 1UL+i );
    FD_TEST( sess->grpc_client );
    fd_grpc_client_set_authority( sess->grpc_client, "127.0.0.1", 9UL, (ushort)( 9000U+i ) );
    peer[ i ] = -1;
  }
  fd_yucacl_block_init( ctx );
}

/* The input ************************************************************/

struct fuzz_in {
  uchar const * p;
  ulong         sz;
};

typedef struct fuzz_in fuzz_in_t;

static ulong
in_bytes( fuzz_in_t * in,
          void *      out,
          ulong       sz ) {
  sz = fd_ulong_min( sz, in->sz );
  if( out ) fd_memcpy( out, in->p, sz );
  in->p  += sz;
  in->sz -= sz;
  return sz;
}

static uchar
in_u8( fuzz_in_t * in ) {
  uchar b = 0;
  in_bytes( in, &b, 1UL );
  return b;
}

static ushort
in_u16( fuzz_in_t * in ) {
  uchar b[ 2 ] = {0};
  in_bytes( in, b, 2UL );
  return (ushort)( b[ 0 ] | ( b[ 1 ]<<8 ) );
}

static uint
in_u32( fuzz_in_t * in ) {
  uchar b[ 4 ] = {0};
  in_bytes( in, b, 4UL );
  return (uint)b[ 0 ] | ( (uint)b[ 1 ]<<8 ) | ( (uint)b[ 2 ]<<16 ) | ( (uint)b[ 3 ]<<24 );
}

/* Direct mode **********************************************************/

static void
fuzz_direct( fuzz_in_t * in ) {
  uchar cfg = in_u8( in );
  ctx_new( 1UL+( cfg&1U ), 1UL+( (cfg>>1)&3U ), !(cfg&0x20), !(cfg&0x80) );

  /* Session 0 live and healthy (its socket is never touched), standby
     or not, active or not (no block builder reported, with the bundle
     tile); the leader slot known or not, the builder's or not */
  fd_yucacl_session_t * sess = &ctx->session[ 0 ];
  sess->tcp_sock           = INT_MAX;
  sess->tcp_sock_connected = 1;
  sess->live               = 1;
  sess->config_ok          = 1;
  sess->standby            = (cfg>>3)&1;
  if( cfg&0x10 ) ctx->leader_state = (fd_yucacl_leader_state_t){ .slot = 312000124UL, .slot_end_ns = fuzz_now+400000000L };
  fd_yucacl_refresh_active( ctx );
  ctx->leader_owned = ctx->active_idx==0UL && (cfg&0x10) && !(cfg&0x40);
  if( ctx->active_idx==0UL ) {
    fd_yucacl_tpu_advert( ctx );
    fd_yucacl_block_own( ctx );
  }

  while( in->sz ) {
    ushort len = in_u16( in );
    uchar  msg[ FD_YUCACL_BUF_MAX ];
    ulong  sz  = in_bytes( in, msg, len>>2 );
    static ulong const req[ 4 ] = { FD_YUCACL_REQ_CHALLENGE, FD_YUCACL_REQ_CONFIG, FD_YUCACL_REQ_STREAM, FD_YUCACL_REQ_BUNDLE };
    ulong r = req[ len&3U ];
    if( r==FD_YUCACL_REQ_BUNDLE ) r += (ulong)( len>>2 )%ctx->bundle_stream_cnt;
    if( r==FD_YUCACL_REQ_CHALLENGE ) sess->challenge_wait = 1;
    if( r==FD_YUCACL_REQ_CONFIG    ) sess->config_wait    = 1;
    fd_yucacl_grpc_rx_msg( sess, msg, sz, r );
    fd_yucacl_batch_drain( ctx, vstem );
  }
  sess->tcp_sock = -1; /* never opened */
}

/* HTTP/2 mode **********************************************************/

/* fuzz_connect does the TCP connect of a session whose backoff is over:
   a socketpair, the builder at its other end */

static void
fuzz_connect( ulong i ) {
  fd_yucacl_session_t * sess = &ctx->session[ i ];
  int sv[ 2 ];
  FD_TEST( !socketpair( AF_UNIX, SOCK_STREAM|SOCK_NONBLOCK|SOCK_CLOEXEC, 0, sv ) );
  sess->tcp_sock = sv[ 0 ];
  sess->last_rx  = fuzz_now;
  peer[ i ]      = sv[ 1 ];
}

static void
fuzz_peer_close( ulong i ) {
  if( peer[ i ]<0 ) return;
  FD_TEST( !close( peer[ i ] ) );
  peer[ i ] = -1;
}

/* fuzz_drive steps the sessions as the tile does: each connects once
   its backoff is over (not while halted), and is driven a few times so
   that what it owes after a read goes out; the builder reads and drops
   what the client sent; then the active session is refreshed. */

static void
fuzz_drive( void ) {
  for( ulong i=0UL; i<ctx->session_cnt; i++ ) {
    fd_yucacl_session_t * sess = &ctx->session[ i ];
    if( sess->tcp_sock<0 ) {
      fuzz_peer_close( i ); /* a keyswitch closed it */
      if( ctx->halted || fuzz_now<sess->backoff_until ) continue;
      fuzz_connect( i );
    }
    for( ulong k=0UL; k<4UL && sess->tcp_sock>=0; k++ ) {
      int busy = 0;
      fd_yucacl_session_drive( sess, fuzz_now, &busy );
      if( !busy ) break;
    }
    if( sess->tcp_sock<0 ) fuzz_peer_close( i );
    if( peer[ i ]>=0 ) {
      uchar sink[ 65536 ];
      while( recv( peer[ i ], sink, sizeof(sink), MSG_DONTWAIT )>0L ) {}
    }
  }
  fd_yucacl_refresh_active( ctx );
}

static void
fuzz_h2( fuzz_in_t * in ) {
  uchar cfg = in_u8( in );
  ctx_new( 1UL+( cfg&1U ), 1UL+( (cfg>>1)&3U ), !(cfg&0x08), !(cfg&0x10) );

  ulong op_cnt = 0UL;
  while( in->sz && op_cnt++<4096UL ) {
    uchar op = in_u8( in );
    switch( op&7U ) {

    case 0: case 1: { /* the builder writes, then the sessions step */
      ulong  i   = (ulong)( op&1U )%ctx->session_cnt;
      ushort len = in_u16( in );
      uchar  buf[ 65536 ];
      ulong  sz  = in_bytes( in, buf, len );
      if( peer[ i ]>=0 && sz ) (void)send( peer[ i ], buf, sz, MSG_DONTWAIT|MSG_NOSIGNAL );
      fuzz_drive();
      break;
    }

    case 2: /* the clock moves, 1 ms to 8 s */
      fuzz_now += (long)( 1UL+(ulong)in_u8( in ) )*32000000L;
      fuzz_drive();
      break;

    case 3: { /* pack's leader state */
      /* each read in its own statement: the bytes are read in order */
      uchar b      = in_u8( in );
      long  end    = fuzz_now+(long)in_u8( in )*4000000L-100000000L;
      uint  cu     = in_u32( in );
      uchar own    = in_u8( in ); /* pack's mode: in client mode unless bit 0, its generation the tile's unless bit 1 */
      fd_yucacl_leader_state_t ls = {
        .slot                     = (b&0x80) ? ULONG_MAX : 312000120UL+(b&7U),
        .slot_end_ns              = (b&0x40) ? 0L : end,
        .slot_cu_budget_remaining = cu,
        .has_parent               = !!(b&0x20),
        .owned                    = !(own&1U),
        .ownership_gen            = (own&2U) ? (ushort)( own>>2 ) : ctx->ownership_gen,
        .parent_slot              = 312000119UL
      };
      fd_memset( ls.parent_block_id, (b&0x10) ? 0 : in_u8( in ), 32UL );
      fd_yucacl_client_leader_state( ctx, &ls, 0L );
      fuzz_drive();
      break;
    }

    case 4: { /* a result from pack, execle or motor */
      uchar b   = in_u8( in );
      uchar cnt = (uchar)( 1U+( b%FD_YUCACL_TXN_MAX ) );
      ushort gen = ( b&0x80 ) ? in_u16( in ) : ctx->session[ ((b>>6)&1U)%ctx->session_cnt ].scheduler_gen;
      uint   seq_id = in_u32( in );
      ulong  slot   = 312000120UL+(in_u8( in )&7U);
      fd_yucacl_result_t res = fd_yucacl_result_base( seq_id, gen, slot, cnt );
      uchar k = in_u8( in );
      res.execution_success   = k&1U;
      res.batch_err           = (k>>1)&1U;
      res.deser_index         = in_u8( in );
      res.deser_reason        = in_u8( in );
      res.scheduling_error    = (k&4U) ? (ushort)( in_u8( in )%3U ) : FD_YUCACL_SCHED_ERR_NONE;
      res.transaction_err_cnt = (k>>3)&7U;
      in_bytes( in, res.transaction_err,  FD_YUCACL_TXN_MAX );
      in_bytes( in, res.sanitize_success, FD_YUCACL_TXN_MAX );
      in_bytes( in, res.consumed_cus,     sizeof(res.consumed_cus) );
      fd_yucacl_result_enqueue( ctx, &res );
      fuzz_drive();
      break;
    }

    case 5: /* the tile's after_credit, pack acknowledging a retired generation; with bit 3 the
               block engine reports a block builder first, noticed by the housekeeping */
      if( op&8U ) {
        fd_yucacl_fee_write( fee, fee_pubkey, 8UL, fuzz_now+(long)300e9 );
        fd_yucacl_block_builder_poll( ctx );
        fd_yucacl_refresh_active( ctx );
      }
      fd_yucacl_fanout( ctx, fd_yucacl_client_config( ctx ), fuzz_now, NULL );
      if( blk_gen!=ULONG_MAX && ( blk_gen&1UL ) ) blk_gen &= ~1UL;
      fd_yucacl_block_own( ctx );
      fd_yucacl_batch_drain( ctx, vstem );
      break;

    case 6: { /* a Jito bundle the bundle tile tees */
      static fd_yucacl_bundle_t bundle;
      uchar b = in_u8( in );
      bundle.bundle_id  = in_u32( in );
      bundle.txn_cnt    = b&7U;
      bundle.commission = in_u8( in );
      fd_memset( bundle.commission_pubkey, b, 32UL );
      for( ulong t=0UL; t<FD_YUCACL_BUNDLE_TXN_MAX; t++ ) {
        bundle.txn[ t ].payload_sz = (ulong)in_u16( in )%( FD_TXN_MTU+2UL );
        fd_memset( bundle.txn[ t ].payload, (int)t, fd_ulong_min( bundle.txn[ t ].payload_sz, FD_TXN_MTU ) );
      }
      fd_yucacl_bundle_push( ctx, &bundle );
      fuzz_drive();
      break;
    }

    case 7: /* set-identity: the halt, or the unhalt */
      if( !ctx->halted ) {
        fd_memset( ks->bytes, in_u8( in ), 32UL );
        fd_keyswitch_state( ks, FD_KEYSWITCH_STATE_SWITCH_PENDING );
      } else {
        fd_keyswitch_state( ks, FD_KEYSWITCH_STATE_UNHALT_PENDING );
      }
      fd_yucacl_client_keyswitch( ctx );
      fuzz_drive();
      break;
    }
  }

  for( ulong i=0UL; i<ctx->session_cnt; i++ ) {
    if( ctx->session[ i ].tcp_sock>=0 ) FD_TEST( !close( ctx->session[ i ].tcp_sock ) );
    fuzz_peer_close( i );
  }
}

int
LLVMFuzzerTestOneInput( uchar const * data,
                        ulong         size ) {
  if( FD_UNLIKELY( !size ) ) return -1;
  fuzz_now = (long)1.7e18;
  fuzz_in_t in = { .p = data+1, .sz = size-1UL };
  if( data[ 0 ]&1 ) fuzz_h2    ( &in );
  else              fuzz_direct( &in );
  return 0;
}
