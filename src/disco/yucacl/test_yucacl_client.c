/* test_yucacl_client: the yucacl sessions against fake builders in
   process, first one builder (the session itself), then two (the
   active session).  A builder is a loopback TCP listener that speaks the
   HTTP/2 and gRPC bytes of the Yuca's server by hand (frames,
   literal HPACK, the YucaApi messages); the client is
   fd_yucacl_client.c as built, with the sign tile replaced by an
   Ed25519 signer that first refuses what the sign tile would refuse,
   and with the clock driven by the test.  The test plays the admin
   tile's set-identity too: the client's keyswitch, and the sign tile's
   key switched while the client is halted; and the tile's after_credit,
   publishing what the active session's config drives to in-process
   yucacl_gossip and yucacl_shred links, moving the block between pack
   (the status word and the ownership generation, pack's part played by
   hand) and the active builder, and handing its batches to an
   in-process yucacl_verify.  Last, the builder's batches in and their
   results out: what the tile answers itself, and what execle, motor and
   pack answer. */

#define _GNU_SOURCE
#include "../keyguard/fd_keyguard.h"
#include "../keyguard/fd_keyguard_client.h"
#include "../../ballet/ed25519/fd_ed25519.h"

static uchar       test_secret[ 32 ];  /* the sign tile's key */
static uchar       test_public[ 32 ];
static fd_sha512_t test_sha[1];
static ulong       test_sign_cnt;
static long        test_now;
static long        test_clock_step;   /* added to test_now at each read of the clock */
static uchar const * test_identity;     /* the identity the client proves */

static void
test_key( uchar   seed,
          uchar * public_key ) {
  for( ulong i=0UL; i<32UL; i++ ) test_secret[ i ] = (uchar)( seed+i );
  FD_TEST( fd_ed25519_public_from_private( test_public, test_secret, test_sha ) );
  fd_memcpy( public_key, test_public, 32UL );
}

/* test_sign is the sign tile.  The client never asks it to sign while
   the identity it proves is not the sign tile's key. */

static void
test_sign( fd_keyguard_client_t * kg,
           uchar *                sig,
           uchar const *          data,
           ulong                  sz,
           int                    sign_type ) {
  (void)kg;
  FD_TEST( fd_memeq( test_identity, test_public, 32UL ) );
  fd_keyguard_authority_t authority = {0};
  fd_memcpy( authority.identity_pubkey, test_public, 32UL );
  FD_TEST( fd_keyguard_payload_authorize( &authority, data, sz, FD_KEYGUARD_ROLE_YUCACL, sign_type ) );
  fd_ed25519_sign( sig, data, sz, test_public, test_secret, test_sha );
  test_sign_cnt++;
}

#define fd_keyguard_client_sign test_sign
#include "fd_yucacl_client.c"
#undef fd_keyguard_client_sign

static uchar metrics_scratch[ FD_METRICS_FOOTPRINT( 0 ) ] __attribute__((aligned(FD_METRICS_ALIGN)));

#include "../../third_party/nanopb/pb_encode.h"
#include "../../waltz/h2/fd_h2_proto.h"
#include "../../tango/mcache/fd_mcache.h"
#include "../../tango/dcache/fd_dcache.h"
#include <arpa/inet.h>
#include <stdio.h>
#include <stdlib.h>

long
fd_yucacl_now( fd_yucacl_tile_t const * ctx ) {
  (void)ctx;
  test_now += test_clock_step;
  return test_now;
}

/* The fake builder ****************************************************/

#define METHOD_CHALLENGE (0)
#define METHOD_CONFIG    (1)
#define METHOD_STREAM    (2)
#define METHOD_BUNDLES   (3)
#define METHOD_CNT       (4)

static char const * const srv_path[ METHOD_CNT ] = { path_challenge, path_config, path_stream, "/yuca_api.YucaApi/ForwardBundles" };

/* The calls of a connection, by stream id (stream ids are odd and
   rise, so a slot is reused only 32 calls later): its method, and the
   gRPC bytes of a message not received whole yet (a large one spans
   DATA frames). */

#define SRV_CALL_SLOTS (32UL)

struct srv_call {
  uint  id;
  int   method;
  uchar buf[ 1UL<<15 ];
  ulong buf_sz;
};

struct srv_msg {
  int   method;
  uint  stream_id;
  ulong sz;
  uchar pb[ 24576 ];
};

struct srv {
  int                listen;
  int                fd;        /* the accepted connection */
  int                eof;
  int                standby;   /* what its heartbeats say */
  ulong              caps;      /* and the capabilities they announce */
  struct sockaddr_in addr;
  uchar              rx[ 1UL<<18 ];
  ulong              rx_sz;
  int                preface;   /* the client preface came */
  uint               call    [ METHOD_CNT ]; /* the stream id of each method's last call */
  ulong              call_cnt[ METHOD_CNT ];
  struct srv_call    calls[ SRV_CALL_SLOTS ];
  uint               hold;          /* a stream whose window the builder does not open (it holds it), 0 if none */
  int                hold_bundles;  /* it holds all its ForwardBundles streams */
  int                hold_conn;     /* it does not open the connection's window yet (its WINDOW_UPDATE a round trip away) ... */
  ulong              conn_owed;     /* ... these bytes of it */
  ulong              ping_rx;       /* HTTP/2 PINGs received (never acknowledged unless the test does) */
  ulong              ping_payload;  /* the last one's */
  struct srv_msg     msgs[ 512 ];   /* of this connection */
  ulong              msg_cnt;
  ulong              msg_read;      /* what srv_next returned */
};

typedef struct srv srv_t;

static srv_t srvs[ FD_YUCACL_SESSION_MAX ]; /* the primary and the secondary builder */

static void
srv_reset( srv_t * b ) {
  if( b->fd>=0 ) FD_TEST( !close( b->fd ) );
  b->fd       = -1;
  b->eof      = 0;
  b->rx_sz    = 0UL;
  b->preface  = 0;
  b->msg_cnt  = 0UL;
  b->msg_read = 0UL;
  b->hold         = 0U;
  b->hold_bundles = 0;
  b->hold_conn    = 0;
  b->conn_owed    = 0UL;
  b->ping_rx      = 0UL;
  memset( b->calls, 0, sizeof(b->calls) );
}

static int
srv_accept( srv_t * b ) {
  int s = accept4( b->listen, NULL, NULL, SOCK_NONBLOCK );
  if( s<0 ) { FD_TEST( errno==EAGAIN || errno==EWOULDBLOCK ); return 0; }
  int nodelay = 1; /* as the client: no message held back for an ACK the test's clock cannot wait for */
  FD_TEST( !setsockopt( s, IPPROTO_TCP, TCP_NODELAY, &nodelay, sizeof(int) ) );
  srv_reset( b );
  b->fd = s;
  return 1;
}

static void
srv_write( srv_t *      b,
           void const * p,
           ulong        sz ) {
  FD_TEST( send( b->fd, p, sz, MSG_NOSIGNAL )==(long)sz );
}

static void
srv_frame( srv_t *      b,
           uint         type,
           uint         flags,
           uint         stream_id,
           void const * payload,
           ulong        sz ) {
  fd_h2_frame_hdr_t hdr = {
    .typlen      = fd_h2_frame_typlen( type, sz ),
    .flags       = (uchar)flags,
    .r_stream_id = fd_uint_bswap( stream_id )
  };
  srv_write( b, &hdr, sizeof(hdr) );
  if( sz ) srv_write( b, payload, sz );
}

/* srv_poll reads what the client sent and records each call (by the
   path in its HEADERS, a literal) and each gRPC message, reassembled
   across DATA frames.  It opens back the windows of what it read, the
   connection's and the stream's, but for the stream it holds. */

static void
srv_poll( srv_t * b ) {
  if( b->fd<0 || b->eof ) return;
  while( b->rx_sz<sizeof(b->rx) ) {
    long n = recv( b->fd, b->rx+b->rx_sz, sizeof(b->rx)-b->rx_sz, MSG_DONTWAIT );
    if( n==0L ) { b->eof = 1; break; }
    if( n<0L  ) { FD_TEST( errno==EAGAIN || errno==EWOULDBLOCK || errno==ECONNRESET ); if( errno==ECONNRESET ) b->eof = 1; break; }
    b->rx_sz += (ulong)n;
  }
  ulong off = 0UL;
  if( !b->preface ) {
    static char const preface[] = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
    if( b->rx_sz<sizeof(preface)-1UL ) return;
    FD_TEST( fd_memeq( b->rx, preface, sizeof(preface)-1UL ) );
    b->preface = 1;
    off = sizeof(preface)-1UL;
  }
  while( b->rx_sz-off>=sizeof(fd_h2_frame_hdr_t) ) {
    fd_h2_frame_hdr_t hdr;
    fd_memcpy( &hdr, b->rx+off, sizeof(hdr) );
    ulong sz = fd_h2_frame_length( hdr.typlen );
    if( b->rx_sz-off<sizeof(hdr)+sz ) break;
    uchar const *     payload   = b->rx+off+sizeof(hdr);
    uint              stream_id = fd_h2_frame_stream_id( hdr.r_stream_id );
    struct srv_call * call      = &b->calls[ (stream_id>>1) % SRV_CALL_SLOTS ];
    switch( fd_h2_frame_type( hdr.typlen ) ) {
    case FD_H2_FRAME_TYPE_HEADERS:
      for( int m=0; m<METHOD_CNT; m++ ) {
        if( memmem( payload, sz, srv_path[ m ], strlen( srv_path[ m ] ) ) ) {
          b->call[ m ] = stream_id;
          b->call_cnt[ m ]++;
          call->id     = stream_id;
          call->method = m;
          call->buf_sz = 0UL;
        }
      }
      break;
    case FD_H2_FRAME_TYPE_DATA: {
      FD_TEST( call->id==stream_id && call->buf_sz+sz<=sizeof(call->buf) );
      fd_memcpy( call->buf+call->buf_sz, payload, sz );
      call->buf_sz += sz;
      for(;;) {
        if( call->buf_sz<5UL ) break;
        uint msg_sz; fd_memcpy( &msg_sz, call->buf+1UL, 4UL ); msg_sz = fd_uint_bswap( msg_sz );
        if( call->buf_sz<5UL+msg_sz ) break;
        FD_TEST( msg_sz<=sizeof(b->msgs[0].pb) && b->msg_cnt<sizeof(b->msgs)/sizeof(b->msgs[0]) );
        struct srv_msg * msg = &b->msgs[ b->msg_cnt++ ];
        msg->method    = call->method;
        msg->stream_id = stream_id;
        msg->sz        = msg_sz;
        fd_memcpy( msg->pb, call->buf+5UL, msg_sz );
        memmove( call->buf, call->buf+5UL+msg_sz, call->buf_sz-5UL-msg_sz );
        call->buf_sz -= 5UL+msg_sz;
      }
      if( sz ) {
        uint inc = fd_uint_bswap( (uint)sz );
        if( b->hold_conn ) b->conn_owed += sz;
        else               srv_frame( b, FD_H2_FRAME_TYPE_WINDOW_UPDATE, 0U, 0U, &inc, 4UL );
        int held = stream_id==b->hold || ( b->hold_bundles && call->method==METHOD_BUNDLES );
        if( !held ) srv_frame( b, FD_H2_FRAME_TYPE_WINDOW_UPDATE, 0U, stream_id, &inc, 4UL );
      }
      break;
    }
    case FD_H2_FRAME_TYPE_PING:
      if( !(hdr.flags & FD_H2_FLAG_ACK) ) {
        FD_TEST( sz==8UL );
        fd_memcpy( &b->ping_payload, payload, 8UL );
        b->ping_rx++;
      }
      break;
    default: /* SETTINGS, its ACK, WINDOW_UPDATE ... */
      break;
    }
    off += sizeof(hdr)+sz;
  }
  memmove( b->rx, b->rx+off, b->rx_sz-off );
  b->rx_sz -= off;
}

/* srv_conn_open has b open the connection's window back, all it owes */

static void
srv_conn_open( srv_t * b ) {
  b->hold_conn = 0;
  if( !b->conn_owed ) return;
  uint inc = fd_uint_bswap( (uint)b->conn_owed );
  srv_frame( b, FD_H2_FRAME_TYPE_WINDOW_UPDATE, 0U, 0U, &inc, 4UL );
  b->conn_owed = 0UL;
}

/* srv_settings ends the HTTP/2 handshake: our SETTINGS (the defaults)
   and the ACK of the client's. */

static void
srv_settings( srv_t * b ) {
  srv_frame( b, FD_H2_FRAME_TYPE_SETTINGS, 0U,              0U, NULL, 0UL );
  srv_frame( b, FD_H2_FRAME_TYPE_SETTINGS, FD_H2_FLAG_ACK, 0U, NULL, 0UL );
}

/* The response headers: :status 200 (static index 8), content-type
   (static index 31, a literal value) application/grpc */

static void
srv_headers( srv_t * b,
             uint    stream_id ) {
  static uchar const hpack[] = { 0x88, 0x0f, 0x10, 0x10, 'a','p','p','l','i','c','a','t','i','o','n','/','g','r','p','c' };
  srv_frame( b, FD_H2_FRAME_TYPE_HEADERS, FD_H2_FLAG_END_HEADERS, stream_id, hpack, sizeof(hpack) );
}

/* srv_trailers ends a call with grpc-status status (and grpc-message
   msg if not NULL), with the response headers first if with_headers
   (a trailers-only response). */

static void
srv_trailers( srv_t *      b,
              uint         stream_id,
              uint         status,
              char const * msg,
              int          with_headers ) {
  uchar   hpack[ 256 ];
  uchar * p = hpack;
  if( with_headers ) {
    static uchar const h[] = { 0x88, 0x0f, 0x10, 0x10, 'a','p','p','l','i','c','a','t','i','o','n','/','g','r','p','c' };
    fd_memcpy( p, h, sizeof(h) ); p += sizeof(h);
  }
  char num[ 4 ];
  ulong num_len = (ulong)sprintf( num, "%u", status );
  *p++ = 0x00; *p++ = 11; fd_memcpy( p, "grpc-status", 11UL ); p += 11;
  *p++ = (uchar)num_len;  fd_memcpy( p, num, num_len );       p += num_len;
  if( msg ) {
    ulong len = strlen( msg );
    FD_TEST( len<128UL );
    *p++ = 0x00; *p++ = 12; fd_memcpy( p, "grpc-message", 12UL ); p += 12;
    *p++ = (uchar)len;      fd_memcpy( p, msg, len );             p += len;
  }
  srv_frame( b, FD_H2_FRAME_TYPE_HEADERS, FD_H2_FLAG_END_HEADERS|FD_H2_FLAG_END_STREAM, stream_id, hpack, (ulong)( p-hpack ) );
}

static void
srv_message( srv_t *              b,
             uint                 stream_id,
             pb_msgdesc_t const * fields,
             void const *         msg ) {
  uchar buf[ 4096 ];
  pb_ostream_t os = pb_ostream_from_buffer( buf+5UL, sizeof(buf)-5UL );
  FD_TEST( pb_encode( &os, fields, msg ) );
  buf[ 0 ] = 0;
  uint sz = fd_uint_bswap( (uint)os.bytes_written );
  fd_memcpy( buf+1UL, &sz, 4UL );
  srv_frame( b, FD_H2_FRAME_TYPE_DATA, 0U, stream_id, buf, 5UL+os.bytes_written );
}

static void
srv_unary( srv_t *              b,
           int                  method,
           pb_msgdesc_t const * fields,
           void const *         msg ) {
  uint id = b->call[ method ];
  srv_headers( b, id );
  srv_message( b, id, fields, msg );
  srv_trailers( b, id, FD_GRPC_STATUS_OK, NULL, 0 );
}

static void
srv_challenge( srv_t *      b,
               char const * challenge ) {
  yuca_api_AuthChallengeResponse resp = yuca_api_AuthChallengeResponse_init_zero;
  fd_cstr_ncpy( resp.challenge_to_sign, challenge, sizeof(resp.challenge_to_sign) );
  srv_unary( b, METHOD_CHALLENGE, &yuca_api_AuthChallengeResponse_msg, &resp );
}

static void
srv_config( srv_t * b,
            uint    tpu_port ) {
  yuca_api_ConfigResponse resp = yuca_api_ConfigResponse_init_zero;
  resp.has_yuca_config = 1;
  resp.yuca_config.has_tpu_sock     = 1;
  resp.yuca_config.has_tpu_fwd_sock = 1;
  fd_cstr_ncpy( resp.yuca_config.tpu_sock.ip,     "10.0.0.7", sizeof(resp.yuca_config.tpu_sock.ip)     );
  fd_cstr_ncpy( resp.yuca_config.tpu_fwd_sock.ip, "10.0.0.7", sizeof(resp.yuca_config.tpu_fwd_sock.ip) );
  resp.yuca_config.tpu_sock.port     = tpu_port;
  resp.yuca_config.tpu_fwd_sock.port = tpu_port;
  resp.yuca_config.shred_socks_count = 1;
  fd_cstr_ncpy( resp.yuca_config.shred_socks[ 0 ].ip, "10.0.0.8", sizeof(resp.yuca_config.shred_socks[ 0 ].ip) );
  resp.yuca_config.shred_socks[ 0 ].port = 8001U+(uint)( b-srvs ); /* the secondary's 8002 */
  srv_unary( b, METHOD_CONFIG, &yuca_api_ConfigResponse_msg, &resp );
}

/* srv_send sends a SchedulerResponse on the session's stream: a
   BuilderHeartBeat saying b->standby, or a Ping with id if ping. */

static void
srv_send( srv_t * b,
          int     ping,
          uint    id ) {
  yuca_api_SchedulerResponse resp = yuca_api_SchedulerResponse_init_zero;
  resp.which_versioned_msg = yuca_api_SchedulerResponse_v0_tag;
  if( ping ) {
    resp.versioned_msg.v0.which_resp   = yuca_api_SchedulerResponseV0_ping_tag;
    resp.versioned_msg.v0.resp.ping.id = id;
  } else {
    resp.versioned_msg.v0.which_resp = yuca_api_SchedulerResponseV0_heart_beat_tag;
    resp.versioned_msg.v0.resp.heart_beat.time_sent_microseconds = (ulong)test_now/1000UL;
    resp.versioned_msg.v0.resp.heart_beat.standby                = !!b->standby;
    resp.versioned_msg.v0.resp.heart_beat.capabilities           = b->caps;
  }
  srv_message( b, b->call[ METHOD_STREAM ], &yuca_api_SchedulerResponse_msg, &resp );
}

/* srv_next returns the next message the builder received of method,
   NULL if none came (the others are skipped). */

static struct srv_msg *
srv_next( srv_t * b,
          int     method ) {
  while( b->msg_read<b->msg_cnt ) {
    struct srv_msg * msg = &b->msgs[ b->msg_read++ ];
    if( msg->method==method ) return msg;
  }
  return NULL;
}

/* srv_next_scheduler decodes the next SchedulerMessage the builder
   received, and returns its v0 field tag (0 if none came). */

static pb_size_t
srv_next_scheduler( srv_t *                     b,
                    yuca_api_SchedulerMessage * out ) {
  struct srv_msg * msg = srv_next( b, METHOD_STREAM );
  if( !msg ) return 0;
  *out = (yuca_api_SchedulerMessage)yuca_api_SchedulerMessage_init_zero;
  pb_istream_t is = pb_istream_from_buffer( msg->pb, msg->sz );
  FD_TEST( pb_decode( &is, &yuca_api_SchedulerMessage_msg, out ) );
  FD_TEST( out->which_versioned_msg==yuca_api_SchedulerMessage_v0_tag );
  return out->versioned_msg.v0.which_msg;
}

/* srv_pending counts the messages of method b received and srv_next
   has not returned */

static ulong
srv_pending( srv_t const * b,
             int           method ) {
  ulong cnt = 0UL;
  for( ulong i=b->msg_read; i<b->msg_cnt; i++ ) cnt += b->msgs[ i ].method==method;
  return cnt;
}

/* srv_next_bundles decodes the next ForwardBundlesMessage b received
   into *out, and returns its stream id (0 if none came) */

static uint
srv_next_bundles( srv_t *                          b,
                  yuca_api_ForwardBundlesMessage * out ) {
  struct srv_msg * msg = srv_next( b, METHOD_BUNDLES );
  if( !msg ) return 0U;
  *out = (yuca_api_ForwardBundlesMessage)yuca_api_ForwardBundlesMessage_init_zero;
  pb_istream_t is = pb_istream_from_buffer( msg->pb, msg->sz );
  FD_TEST( pb_decode( &is, &yuca_api_ForwardBundlesMessage_msg, out ) );
  return msg->stream_id;
}

/* srv_leader_states reads every SchedulerMessage b received and not
   read yet, and returns how many were LeaderStates, the last in *out. */

static ulong
srv_leader_states( srv_t *                  b,
                   yuca_types_LeaderState * out ) {
  ulong cnt = 0UL;
  yuca_api_SchedulerMessage msg;
  pb_size_t tag;
  while( (tag = srv_next_scheduler( b, &msg )) ) {
    if( tag!=yuca_api_SchedulerMessageV0_leader_state_tag ) continue;
    *out = msg.versioned_msg.v0.msg.leader_state;
    cnt++;
  }
  return cnt;
}

/* Driving *************************************************************/

static fd_yucacl_tile_t ctx[1];
static void *           grpc_mem[ FD_YUCACL_SESSION_MAX ];
static fd_keyswitch_t * ks;

static fd_yucacl_session_t *
session_of( srv_t const * b ) {
  return &ctx->session[ (ulong)( b-srvs ) ];
}

static ulong
state( srv_t const * b ) {
  return fd_yucacl_session_state( session_of( b ) );
}

static void
pump( void ) {
  fd_yucacl_client_step( ctx, ~0UL );
  for( ulong i=0UL; i<FD_YUCACL_SESSION_MAX; i++ ) srv_poll( &srvs[ i ] );
}

#define RUN_UNTIL( cond ) do {                                     \
    ulong _i = 0UL;                                                \
    while( !(cond) ) { FD_TEST( ++_i<100000UL ); pump(); }         \
  } while(0)

/* RUN_FOR pumps a while without the condition changing */
#define RUN_FOR( n ) do { for( ulong _i=0UL; _i<(n); _i++ ) pump(); } while(0)

static ulong
ls_cnt( int idx ) {
  return ctx->metrics.leader_state[ idx ];
}
#define HB_OK ctx->metrics.heartbeat_tx[ FD_METRICS_ENUM_YUCACL_OUTCOME_V_OK_IDX ]
#define LS_SENT       FD_METRICS_ENUM_YUCACL_LEADER_STATE_V_SENT_IDX
#define LS_REPLACED   FD_METRICS_ENUM_YUCACL_LEADER_STATE_V_REPLACED_IDX
#define LS_NOT_LEADER FD_METRICS_ENUM_YUCACL_LEADER_STATE_V_NOT_LEADER_IDX
#define LS_EXPIRED    FD_METRICS_ENUM_YUCACL_LEADER_STATE_V_EXPIRED_IDX
#define LS_NO_STREAM  FD_METRICS_ENUM_YUCACL_LEADER_STATE_V_NO_STREAM_IDX
#define LS_BLOCKED    FD_METRICS_ENUM_YUCACL_LEADER_STATE_V_BLOCKED_IDX
#define LS_NOT_OWNED  FD_METRICS_ENUM_YUCACL_LEADER_STATE_V_NOT_OWNED_IDX
#define LS_RECLAIMED  FD_METRICS_ENUM_YUCACL_LEADER_STATE_V_RECLAIMED_IDX

/* pack_state: pack publishes ls, its slot opened in client mode in the
   ownership generation the tile is in */

static void
pack_state( fd_yucacl_leader_state_t * ls ) {
  ls->owned         = 1;
  ls->ownership_gen = ctx->ownership_gen;
  fd_yucacl_client_leader_state( ctx, ls, 0L );
}

static void
advance( long ns ) {
  test_now += ns;
}

/* srv_open has builder b listen on an ephemeral loopback port */

static void
srv_open( srv_t * b ) {
  b->fd     = -1;
  b->listen = socket( AF_INET, SOCK_STREAM|SOCK_NONBLOCK, 0 );
  FD_TEST( b->listen>=0 );
  b->addr = (struct sockaddr_in){ .sin_family = AF_INET, .sin_addr.s_addr = htonl( INADDR_LOOPBACK ) };
  FD_TEST( !bind( b->listen, fd_type_pun( &b->addr ), sizeof(b->addr) ) );
  FD_TEST( !listen( b->listen, 8 ) );
  socklen_t addr_sz = sizeof(b->addr);
  FD_TEST( !getsockname( b->listen, fd_type_pun( &b->addr ), &addr_sz ) );
}

/* client_new sets the client up as the tile does, with the first
   session_cnt builders, the identity the sign tile's key; both
   sessions get a gRPC client, as set-yucacl may add the secondary */

/* The block engine's builder report the bundle tile wrote, as the tile
   joins it: reported, unless a test says otherwise */

static fd_yucacl_fee_t test_fee[1];

static void
fee_report( void ) {
  static uchar const pubkey[ 32 ] = { 7 };
  fd_yucacl_fee_write( test_fee, pubkey, 8UL, test_now+(long)300e9 );
}

static void
client_new( ulong session_cnt ) {
  memset( ctx, 0, sizeof(fd_yucacl_tile_t) );
  memset( test_fee, 0, sizeof(test_fee) );
  fee_report();
  ctx->fee             = test_fee;
  ctx->enabled         = 1;
  fd_yucacl_client_init( ctx );
  ctx->session_cnt     = session_cnt;
  ctx->bundle_stream_cnt = 2UL;
  ctx->bundle_in_idx     = ULONG_MAX;
  ctx->active_idx      = ULONG_MAX;
  ctx->last_active_idx = ULONG_MAX;
  ctx->leader_state    = (fd_yucacl_leader_state_t){ .slot = ULONG_MAX };
  ctx->keyswitch       = ks;
  fd_memcpy( ctx->identity, test_public, 32UL );
  fd_base58_encode_32( ctx->identity, NULL, ctx->identity_b58 );
  test_identity = ctx->identity;
  FD_TEST( fd_rng_join( fd_rng_new( ctx->rng, 42U, 0UL ) ) );
  for( ulong i=0UL; i<FD_YUCACL_SESSION_MAX; i++ ) {
    fd_yucacl_session_t * sess = &ctx->session[ i ];
    sess->tile         = ctx;
    sess->idx          = i;
    sess->tcp_sock     = -1;
    sess->reset_reason = -1;
    sess->grpc_client  = fd_grpc_client_new( grpc_mem[ i ], &fd_yucacl_grpc_callbacks, sess->grpc_metrics, sess, FD_YUCACL_BUF_MAX, 1UL+i );
    FD_TEST( sess->grpc_client );
    if( i>=session_cnt ) continue;
    sess->builder_ip4  = srvs[ i ].addr.sin_addr.s_addr;
    sess->builder_port = srvs[ i ].addr.sin_port;
    fd_grpc_client_set_authority( sess->grpc_client, "127.0.0.1", 9UL, fd_ushort_bswap( sess->builder_port ) );
  }
}

/* connect_session takes b's session to a challenge in flight: the TCP
   connect (after the backoff, if it is not connecting already), the
   HTTP/2 handshake, GetAuthChallenge */

static void
connect_session( srv_t * b ) {
  fd_yucacl_session_t * sess     = session_of( b );
  ulong                 call_cnt = b->call_cnt[ METHOD_CHALLENGE ];
  if( sess->tcp_sock<0 ) {
    FD_TEST( state( b )==FD_YUCACL_STATE_DISCONNECTED );
    advance( fd_long_max( sess->backoff_until-test_now, 0L ) );
  }
  RUN_UNTIL( srv_accept( b ) );
  RUN_UNTIL( b->preface );
  FD_TEST( state( b )==FD_YUCACL_STATE_CONNECTING );
  srv_settings( b );
  RUN_UNTIL( b->call_cnt[ METHOD_CHALLENGE ]==call_cnt+1UL );
  FD_TEST( state( b )==FD_YUCACL_STATE_AUTHENTICATING );
}

static char const challenge[] = "challenge-0f3c9a2e-5b1d-4e7a-9c2b-8d6f1e0a4b37";

/* challenge_of is b's challenge: the primary's challenge, the
   secondary's with its last character changed, so that each session
   proves itself with its own */

static void
challenge_of( srv_t const * b,
              char          out[ static sizeof(challenge) ] ) {
  fd_memcpy( out, challenge, sizeof(challenge) );
  if( b!=srvs ) out[ sizeof(challenge)-2UL ] = 'x';
}

/* check_proof checks proof is the one b's session proves itself with,
   as the builder checks it, holds_later_slot_batches announced */

static void
check_proof( srv_t const *                b,
             yuca_types_AuthProof const * proof ) {
  char ch[ sizeof(challenge) ];
  challenge_of( b, ch );
  FD_TEST( strlen( ch )==FD_KEYGUARD_YUCA_AUTH_CHALLENGE_SZ );
  FD_TEST( !strcmp( proof->challenge_to_sign, ch ) );
  uchar pubkey[ 32 ];
  uchar sig   [ 64 ];
  FD_TEST( fd_base58_decode_32( proof->validator_pubkey, pubkey ) );
  FD_TEST( fd_base58_decode_64( proof->signature,        sig    ) );
  FD_TEST( fd_memeq( pubkey, test_public, 32UL ) );
  uchar signed_msg[ FD_KEYGUARD_YUCA_AUTH_SZ ];
  fd_memcpy( signed_msg,                                "X_OFF_CHAIN_YUCA_V1", 20UL );
  fd_memcpy( signed_msg+FD_KEYGUARD_YUCA_AUTH_LABEL_SZ, ch,                    46UL );
  FD_TEST( fd_ed25519_verify( signed_msg, sizeof(signed_msg), sig, pubkey, test_sha )==FD_ED25519_SUCCESS );
  FD_TEST( proof->holds_later_slot_batches );
  FD_TEST( proof->capabilities==( FD_YUCACL_CAP_FORWARD_TXNS | FD_YUCACL_CAP_SLOT_REPORT ) );
}

/* prove answers b's challenge and checks the proof the client opens
   its scheduler stream with. */

static void
prove( srv_t * b ) {
  char ch[ sizeof(challenge) ];
  challenge_of( b, ch );
  ulong sign_cnt = test_sign_cnt;
  srv_challenge( b, ch );
  yuca_api_SchedulerMessage msg;
  pb_size_t tag;
  RUN_UNTIL( (tag = srv_next_scheduler( b, &msg )) );
  FD_TEST( tag==yuca_api_SchedulerMessageV0_auth_proof_tag );
  FD_TEST( test_sign_cnt==sign_cnt+1UL );
  check_proof( b, &msg.versioned_msg.v0.msg.auth_proof );
}

/* go_live takes a proved session to healthy: the proof accepted (the
   first BuilderHeartBeat, saying b->standby), live but not healthy
   before its config, then the config */

static void
go_live( srv_t * b ) {
  ulong config_cnt = b->call_cnt[ METHOD_CONFIG ];
  srv_headers( b, b->call[ METHOD_STREAM ] );
  srv_send( b, 0, 0U );
  RUN_UNTIL( b->call_cnt[ METHOD_CONFIG ]==config_cnt+1UL );
  FD_TEST( state( b )==FD_YUCACL_STATE_LIVE && session_of( b )->standby==b->standby );
  FD_TEST( ctx->active_idx!=(ulong)( b-srvs ) );
  srv_config( b, 9001U+100U*(uint)( b-srvs ) ); /* the secondary's TPU 9101 */
  RUN_UNTIL( state( b )==FD_YUCACL_STATE_HEALTHY );
}

/* The tile's after_credit ***********************************************/

#define OUT_DEPTH (16UL)

static fd_frag_meta_t *  out_mcache[ 2 ];
static ulong             out_seq   [ 2 ];
static ulong             out_depth [ 2 ] = { OUT_DEPTH, OUT_DEPTH };
static int               out_reliable[ 2 ];
static ulong             out_read  [ 2 ];
static fd_stem_context_t stem[1];
static uchar out_gossip_mem[ (OUT_DEPTH+2UL)*FD_CHUNK_SZ ]                               __attribute__((aligned(FD_CHUNK_ALIGN)));
static uchar out_shred_mem [ (OUT_DEPTH+2UL)*(sizeof(fd_yucacl_shred_t)+FD_CHUNK_SZ) ] __attribute__((aligned(FD_CHUNK_ALIGN)));

/* fanout_new gives the client its yucacl_gossip and yucacl_shred links,
   gossip having read all of the first */

static ulong gossip_fseq;

static void
fanout_new( void ) {
  for( ulong i=0UL; i<2UL; i++ ) {
    if( !out_mcache[ i ] ) {
      void * mem = aligned_alloc( fd_mcache_align(), fd_mcache_footprint( OUT_DEPTH, 0UL ) );
      FD_TEST( mem );
      out_mcache[ i ] = fd_mcache_join( fd_mcache_new( mem, OUT_DEPTH, 0UL, 0UL ) );
      FD_TEST( out_mcache[ i ] );
    }
    out_read[ i ] = out_seq[ i ];
  }
  *stem = (fd_stem_context_t){ .mcaches = out_mcache, .seqs = out_seq, .depths = out_depth, .out_reliable = out_reliable };
  ctx->gossip_out  = (fd_yucacl_out_t){ .idx = 0UL, .mem = (fd_wksp_t *)out_gossip_mem, .wmark = ( sizeof(out_gossip_mem)-sizeof(fd_yucacl_gossip_t) )/FD_CHUNK_SZ };
  ctx->shred_out   = (fd_yucacl_out_t){ .idx = 1UL, .mem = (fd_wksp_t *)out_shred_mem,  .wmark = ( sizeof(out_shred_mem)-sizeof(fd_yucacl_shred_t) )/FD_CHUNK_SZ };
  ctx->gossip_fseq = &gossip_fseq;
}

/* fanout runs what after_credit runs after a step, and returns the
   frag it published to link i (0 yucacl_gossip, 1 yucacl_shred), NULL
   if none */

static void const * fanout_frag[ 2 ];

static void
fanout( void ) {
  fd_yucacl_fanout( ctx, fd_yucacl_client_config( ctx ), test_now, stem );
  for( ulong i=0UL; i<2UL; i++ ) {
    fanout_frag[ i ] = NULL;
    FD_TEST( out_seq[ i ]-out_read[ i ]<=1UL );
    if( out_read[ i ]==out_seq[ i ] ) continue;
    fd_frag_meta_t const * meta = out_mcache[ i ] + fd_mcache_line_idx( out_read[ i ]++, OUT_DEPTH );
    fanout_frag[ i ] = fd_chunk_to_laddr_const( i ? (fd_wksp_t *)out_shred_mem : (fd_wksp_t *)out_gossip_mem, meta->chunk );
  }
  gossip_fseq = out_seq[ 0 ]; /* gossip reads it */
}

/* advert returns the TPU port gossip was told to advertise (0: its
   own), checking the TPU forwards that go with it */

static ulong
advert( void ) {
  fd_yucacl_gossip_t const * g = fanout_frag[ 0 ];
  FD_TEST( g );
  if( !g->tpu.l ) { FD_TEST( !g->tpu_fwd.l ); return 0UL; }
  FD_TEST( g->tpu.addr==FD_IP4_ADDR( 10, 0, 0, 7 ) && g->tpu_fwd.l==g->tpu.l );
  return fd_ushort_bswap( g->tpu.port );
}

/* receiver returns the shred receiver's port the shred tiles were told,
   0 for none */

static ulong
receiver( void ) {
  fd_yucacl_shred_t const * s = fanout_frag[ 1 ];
  FD_TEST( s && s->cnt<=1UL );
  if( !s->cnt ) return 0UL;
  FD_TEST( s->sock[ 0 ].addr==FD_IP4_ADDR( 10, 0, 0, 8 ) );
  return fd_ushort_bswap( s->sock[ 0 ].port );
}

/* The bundle tile's tee *************************************************/

/* bundle_make fills a bundle of id with txn_cnt transactions of sz
   bytes, each byte derived from the bundle, the transaction and its
   offset */

static fd_yucacl_bundle_t bundle;

static fd_yucacl_bundle_t const *
bundle_make( ulong id,
             ulong txn_cnt,
             ulong sz ) {
  memset( &bundle, 0, sizeof(bundle) );
  bundle.bundle_id  = id;
  bundle.txn_cnt    = txn_cnt;
  bundle.commission = (uchar)( id%101UL );
  for( ulong i=0UL; i<32UL; i++ ) bundle.commission_pubkey[ i ] = (uchar)( id+i );
  for( ulong t=0UL; t<txn_cnt && t<FD_YUCACL_BUNDLE_TXN_MAX; t++ ) {
    bundle.txn[ t ].payload_sz = sz;
    for( ulong i=0UL; i<fd_ulong_min( sz, FD_TXN_MTU ); i++ ) bundle.txn[ t ].payload[ i ] = (uchar)( id*7UL+t*13UL+i );
  }
  return &bundle;
}

static yuca_api_ForwardBundlesMessage fbm;

/* check_bundle checks fbm is the bundle bundle_make makes */

static void
check_bundle( ulong id,
              ulong txn_cnt,
              ulong sz ) {
  FD_TEST( fbm.which_msg==yuca_api_ForwardBundlesMessage_forwarded_bundle_tag );
  yuca_types_ForwardedBundle const * fb = &fbm.msg.forwarded_bundle;
  fd_yucacl_bundle_t const * want = bundle_make( id, txn_cnt, sz );
  FD_TEST( fb->bundle_id==id && fb->commission==want->commission && fb->packets_count==txn_cnt );
  char pubkey[ FD_BASE58_ENCODED_32_SZ ];
  fd_base58_encode_32( want->commission_pubkey, NULL, pubkey );
  FD_TEST( !strcmp( fb->commission_pubkey, pubkey ) );
  for( ulong t=0UL; t<txn_cnt; t++ ) {
    yuca_types_Packet const * pkt = &fb->packets[ t ];
    FD_TEST( pkt->data.size==sz && fd_memeq( pkt->data.bytes, want->txn[ t ].payload, sz ) );
    FD_TEST( pkt->has_meta && pkt->meta.size==sz && pkt->meta.has_flags );
    FD_TEST( pkt->meta.flags.revert_on_error && !pkt->meta.flags.simple_vote_tx );
  }
}

/* next_bundle checks the next ForwardBundlesMessage b received is
   bundle_make's, returning its stream id */

static uint
next_bundle( srv_t * b,
             ulong   id,
             ulong   txn_cnt,
             ulong   sz ) {
  uint s = srv_next_bundles( b, &fbm );
  FD_TEST( s );
  check_bundle( id, txn_cnt, sz );
  return s;
}

#define DROPPED( r ) ctx->metrics.bundle_dropped[ FD_METRICS_ENUM_YUCACL_BUNDLE_DROP_V_##r##_IDX ]

/* heartbeat has b say b->standby, and waits for the active session to
   be active_idx */

static void
heartbeat( srv_t * b,
           int     standby,
           ulong   active_idx ) {
  b->standby = standby;
  srv_send( b, 0, 0U );
  RUN_UNTIL( session_of( b )->standby==standby );
  RUN_UNTIL( ctx->active_idx==active_idx );
}

/* The builder's batches *************************************************/

FD_IMPORT_BINARY( sample_vote, "src/disco/pack/sample_vote.bin" );

/* tx_make writes into buf a legacy transaction of fee payer id that
   parses (one instruction of a readonly program), and returns its size */

static ulong
tx_make( uchar * buf,
         ulong   id ) {
  uchar * p = buf;
  *p++ = 1;
  memset( p, 0x5a, 64UL ); fd_memcpy( p, &id, 8UL ); p += 64;
  *p++ = 1; *p++ = 0; *p++ = 1;
  *p++ = 2;
  memset( p, 0x11, 32UL ); fd_memcpy( p, &id, 8UL ); p += 32;
  memset( p, 0x22, 32UL ); p += 32;
  memset( p, 0x33, 32UL ); p += 32; /* the recent blockhash */
  *p++ = 1; *p++ = 1; *p++ = 0; *p++ = 0;
  return (ulong)( p-buf );
}

/* tbatch_t is an AtomicTxnBatch the fake builder sends */

#define TB_TXN_MAX (8UL)

typedef struct {
  uint  seq_id;
  ulong slot;
  int   revert;
  ulong cnt;
  ulong sz[ TB_TXN_MAX ];
  uchar pl[ TB_TXN_MAX ][ FD_TPU_MTU ];
} tbatch_t;

static tbatch_t tb[ 16 ];
static ulong    tb_cnt;

static tbatch_t *
tb_add( uint  seq_id,
        ulong slot,
        int   revert ) {
  FD_TEST( tb_cnt<16UL );
  tbatch_t * b = &tb[ tb_cnt++ ];
  b->seq_id = seq_id;
  b->slot   = slot;
  b->revert = revert;
  b->cnt    = 0UL;
  return b;
}

static void
tb_txn( tbatch_t * b,
        ulong      id ) {
  FD_TEST( b->cnt<TB_TXN_MAX );
  b->sz[ b->cnt ] = tx_make( b->pl[ b->cnt ], id );
  b->cnt++;
}

static void
tb_raw( tbatch_t *    b,
        uchar const * p,
        ulong         sz ) {
  FD_TEST( b->cnt<TB_TXN_MAX && sz<=FD_TPU_MTU );
  fd_memcpy( b->pl[ b->cnt ], p, sz );
  b->sz[ b->cnt ] = sz;
  b->cnt++;
}

static bool
tb_encode_packets( pb_ostream_t *     s,
                   pb_field_t const * field,
                   void * const *     arg ) {
  tbatch_t const * b = *arg;
  for( ulong i=0UL; i<b->cnt; i++ ) {
    static yuca_types_Packet p;
    p = (yuca_types_Packet)yuca_types_Packet_init_zero;
    p.data.size = (pb_size_t)b->sz[ i ];
    fd_memcpy( p.data.bytes, b->pl[ i ], b->sz[ i ] );
    p.has_meta                   = 1;
    p.meta.size                  = b->sz[ i ];
    p.meta.has_flags             = 1;
    p.meta.flags.revert_on_error = !!b->revert;
    if( !pb_encode_tag_for_field( s, field ) || !pb_encode_submessage( s, yuca_types_Packet_fields, &p ) ) return false;
  }
  return true;
}

static bool
tb_encode_batches( pb_ostream_t *     s,
                   pb_field_t const * field,
                   void * const *     arg ) {
  (void)arg;
  for( ulong i=0UL; i<tb_cnt; i++ ) {
    yuca_types_AtomicTxnBatch m = yuca_types_AtomicTxnBatch_init_zero;
    m.seq_id                = tb[ i ].seq_id;
    m.max_schedule_slot     = tb[ i ].slot;
    m.packets.funcs.encode  = tb_encode_packets;
    m.packets.arg           = &tb[ i ];
    if( !pb_encode_tag_for_field( s, field ) || !pb_encode_submessage( s, yuca_types_AtomicTxnBatch_fields, &m ) ) return false;
  }
  return true;
}

/* srv_batches sends the batches added since the last, a
   MultipleAtomicTxnBatch on b's scheduler stream, in DATA frames of at
   most 16 KiB */

static void
srv_batches( srv_t * b ) {
  yuca_api_SchedulerResponse resp = yuca_api_SchedulerResponse_init_zero;
  resp.which_versioned_msg       = yuca_api_SchedulerResponse_v0_tag;
  resp.versioned_msg.v0.which_resp = yuca_api_SchedulerResponseV0_multiple_atomic_txn_batch_tag;
  resp.versioned_msg.v0.resp.multiple_atomic_txn_batch.batches.funcs.encode = tb_encode_batches;
  static uchar buf[ 1UL<<15 ];
  pb_ostream_t os = pb_ostream_from_buffer( buf+5UL, sizeof(buf)-5UL );
  FD_TEST( pb_encode( &os, &yuca_api_SchedulerResponse_msg, &resp ) );
  buf[ 0 ] = 0;
  uint sz = fd_uint_bswap( (uint)os.bytes_written );
  fd_memcpy( buf+1UL, &sz, 4UL );
  for( ulong off=0UL; off<5UL+os.bytes_written; off+=16384UL ) {
    srv_frame( b, FD_H2_FRAME_TYPE_DATA, 0U, b->call[ METHOD_STREAM ], buf+off, fd_ulong_min( 16384UL, 5UL+os.bytes_written-off ) );
  }
  tb_cnt = 0UL;
}

/* pb_find finds field want, length delimited, in s and opens it as sub:
   1 if found, 0 if not */

static int
pb_find( pb_istream_t * s,
         uint32_t       want,
         pb_istream_t * sub ) {
  while( s->bytes_left ) {
    pb_wire_type_t wt;
    uint32_t       tag;
    bool           eof;
    FD_TEST( pb_decode_tag( s, &wt, &tag, &eof ) );
    if( tag==want && wt==PB_WT_STRING ) { FD_TEST( pb_make_string_substream( s, sub ) ); return 1; }
    FD_TEST( pb_skip_field( s, wt ) );
  }
  return 0;
}

/* tres_t is a result as the builder decodes it */

typedef struct {
  uint                                  seq_id;
  uint                                  residence_us;
  uint                                  queue_us;
  uint                                  not_ready_us;
  uint                                  head_us;
  int                                   committed;
  yuca_types_NotCommitted               nc;
  ulong                                 txn_cnt;
  yuca_types_TransactionCommittedResult txn[ FD_YUCACL_TXN_MAX ];
} tres_t;

static tres_t tres[ FD_YUCACL_RESULTS_PER_MSG ];

/* srv_results decodes the next MultipleAtomicTxnBatchResult b received
   into tres (the other scheduler messages skipped), and returns how
   many results it holds, 0 if none came */

static ulong
srv_results( srv_t * b ) {
  struct srv_msg * msg;
  while( (msg = srv_next( b, METHOD_STREAM )) ) {
    pb_istream_t s = pb_istream_from_buffer( msg->pb, msg->sz );
    pb_istream_t v0, multi, r;
    if( !pb_find( &s, yuca_api_SchedulerMessage_v0_tag, &v0 ) ) continue;
    if( !pb_find( &v0, yuca_api_SchedulerMessageV0_multiple_atomic_txn_batch_result_tag, &multi ) ) continue;
    ulong n = 0UL;
    while( pb_find( &multi, yuca_types_MultipleAtomicTxnBatchResult_results_tag, &r ) ) {
      FD_TEST( n<FD_YUCACL_RESULTS_PER_MSG );
      tres_t * t = &tres[ n++ ];
      memset( t, 0, sizeof(tres_t) );
      pb_istream_t r2 = r;
      yuca_types_AtomicTxnBatchResult res = yuca_types_AtomicTxnBatchResult_init_zero;
      FD_TEST( pb_decode( &r2, &yuca_types_AtomicTxnBatchResult_msg, &res ) );
      t->seq_id       = res.seq_id;
      t->residence_us = res.leader_residence_us;
      t->queue_us     = res.leader_queue_us;
      t->not_ready_us = res.leader_not_ready_us;
      t->head_us      = res.leader_head_us;
      t->committed    = res.which_result==yuca_types_AtomicTxnBatchResult_committed_tag;
      if( !t->committed ) {
        FD_TEST( res.which_result==yuca_types_AtomicTxnBatchResult_not_committed_tag );
        t->nc = res.result.not_committed;
      } else {
        pb_istream_t c, tr;
        FD_TEST( pb_find( &r, yuca_types_AtomicTxnBatchResult_committed_tag, &c ) );
        while( pb_find( &c, yuca_types_Committed_transaction_results_tag, &tr ) ) {
          FD_TEST( t->txn_cnt<FD_YUCACL_TXN_MAX );
          FD_TEST( pb_decode( &tr, &yuca_types_TransactionCommittedResult_msg, &t->txn[ t->txn_cnt++ ] ) );
          FD_TEST( pb_close_string_substream( &c, &tr ) );
        }
        FD_TEST( pb_close_string_substream( &r, &c ) );
      }
      FD_TEST( pb_close_string_substream( &multi, &r ) );
    }
    return n;
  }
  return 0UL;
}

/* tres_find returns the result of seq_id among the n decoded */

static tres_t const *
tres_find( ulong n,
           uint  seq_id ) {
  for( ulong i=0UL; i<n; i++ ) if( tres[ i ].seq_id==seq_id ) return &tres[ i ];
  FD_LOG_ERR(( "no result for batch %u", seq_id ));
}

/* The status word, the ownership generation (pack plays it by hand),
   and yucacl_verify */

#define VERIFY_DEPTH (128UL)

static ulong             blk_status;
static ulong             blk_gen;
static fd_frag_meta_t *  verify_mcache;
static uchar *           verify_base;
static ulong             verify_seq;
static ulong             verify_read;
static ulong             verify_depth = VERIFY_DEPTH;
static int               verify_reliable;
static fd_stem_context_t vstem[1];

static void
block_new( void ) {
  if( !verify_mcache ) {
    verify_mcache = fd_mcache_join( fd_mcache_new( aligned_alloc( fd_mcache_align(), fd_mcache_footprint( VERIFY_DEPTH, 0UL ) ), VERIFY_DEPTH, 0UL, 0UL ) );
    ulong data_sz = fd_dcache_req_data_sz( FD_TPU_PARSED_MTU, VERIFY_DEPTH, FD_YUCACL_DRAIN_MAX, 1 );
    verify_base   = aligned_alloc( fd_dcache_align(), fd_ulong_align_up( fd_dcache_footprint( data_sz, 0UL ), fd_dcache_align() ) );
    FD_TEST( verify_mcache && fd_dcache_join( fd_dcache_new( verify_base, data_sz, 0UL ) ) );
  }
  uchar * dcache = fd_dcache_join( verify_base );
  ulong   chunk0 = fd_dcache_compact_chunk0( verify_base, dcache );
  ctx->verify_out = (fd_yucacl_out_t){ .idx = 0UL, .mem = (fd_wksp_t *)verify_base, .chunk0 = chunk0, .chunk = chunk0,
                                       .wmark = fd_dcache_compact_wmark( verify_base, dcache, FD_TPU_PARSED_MTU ) };
  verify_read = verify_seq;
  *vstem = (fd_stem_context_t){ .mcaches = &verify_mcache, .seqs = &verify_seq, .depths = &verify_depth, .out_reliable = &verify_reliable };
  blk_status  = ULONG_MAX; /* as the topology creates them */
  blk_gen     = ULONG_MAX;
  ctx->status = &blk_status;
  ctx->gen    = &blk_gen;
  fd_yucacl_block_init( ctx );
  FD_TEST( !blk_status && !blk_gen );
}

/* tile_credit runs what the tile's after_credit runs: the fanout (gossip
   reading it if gossip_reads), the block's owner, the drain.  Returns
   block_own's wait. */

static int
tile_credit( int gossip_reads ) {
  fd_yucacl_fanout( ctx, fd_yucacl_client_config( ctx ), test_now, stem );
  for( ulong i=0UL; i<2UL; i++ ) out_read[ i ] = out_seq[ i ];
  if( gossip_reads ) gossip_fseq = out_seq[ 0 ];
  int wait = fd_yucacl_block_own( ctx );
  fd_yucacl_batch_drain( ctx, vstem );
  return wait;
}

/* verify_next returns the next transaction handed to verify, NULL if none */

static fd_txn_m_t const *
verify_next( void ) {
  if( verify_read==verify_seq ) return NULL;
  fd_frag_meta_t const * meta = verify_mcache + fd_mcache_line_idx( verify_read, VERIFY_DEPTH );
  FD_TEST( meta->seq==verify_read );
  verify_read++;
  fd_txn_m_t const * txnm = fd_chunk_to_laddr_const( verify_base, meta->chunk );
  FD_TEST( meta->sz==fd_txn_m_realized_footprint( txnm, !!txnm->txn_t_sz, 0 ) );
  return txnm;
}

/* check_verify checks txnm is member idx of cnt of batch seq_id of
   builder session sess, for slot, handed over in generation gen, its
   payload tx_make's of id (garbage if id is ULONG_MAX) */

static void
check_verify( fd_txn_m_t const * txnm,
              ulong              sess,
              uint               seq_id,
              ulong              slot,
              ushort             gen,
              uchar              idx,
              uchar              cnt,
              int                revert,
              ulong              id ) {
  FD_TEST( txnm && txnm->source_tpu==FD_TXN_M_TPU_SOURCE_YUCA );
  FD_TEST( txnm->yucacl.seq_id==seq_id && txnm->yucacl.scheduler_gen==ctx->session[ sess ].scheduler_gen );
  FD_TEST( txnm->yucacl.ownership_gen==gen && txnm->yucacl.max_schedule_slot==slot );
  FD_TEST( txnm->yucacl.batch_idx==idx && txnm->yucacl.txn_cnt==cnt && txnm->yucacl.revert_on_error==revert );
  FD_TEST( !txnm->yucacl.preprocess_failed );
  FD_TEST( txnm->block_engine.bundle_id==( revert ? (ulong)seq_id+1UL : 0UL ) );
  FD_TEST( txnm->block_engine.bundle_txn_cnt==( revert && !idx ? (ulong)cnt : 0UL ) );
  FD_TEST( txnm->first_seen_nanos>0L );
  if( id==ULONG_MAX ) { FD_TEST( !txnm->txn_t_sz ); return; }
  uchar want[ FD_TPU_MTU ];
  ulong want_sz = tx_make( want, id );
  FD_TEST( txnm->payload_sz==want_sz && fd_memeq( fd_txn_m_payload_const( txnm ), want, want_sz ) );
  FD_TEST( txnm->txn_t_sz && fd_txn_m_txn_t_const( txnm )->signature_cnt==1 );
}

#define BATCH_RX( r ) ctx->metrics.batch_rx[ FD_METRICS_ENUM_YUCACL_BATCH_RX_V_##r##_IDX ]

/* The runtime control (set-yucacl, get-yucacl) *************************/

static fd_yucacl_ctl_t       ctl_mem[1];
static fd_yucacl_ctl_reply_t reply;

/* ctl_run plays the admin tile handing req to the tile, and the tile's
   housekeeping applying it: nothing is applied before the housekeeping,
   the reply comes after it */

static void
ctl_run( fd_yucacl_ctl_req_t const * req ) {
  fd_yucacl_ctl_request( ctx->ctl, req );
  FD_TEST( !fd_yucacl_ctl_reply_take( ctx->ctl, &reply ) );
  fd_yucacl_client_ctl( ctx );
  FD_TEST( fd_yucacl_ctl_reply_take( ctx->ctl, &reply ) );
  FD_TEST( ctx->ctl->state==FD_YUCACL_CTL_STATE_IDLE );
}

static fd_yucacl_ctl_req_t
ctl_enable( int enable ) {
  return (fd_yucacl_ctl_req_t){ .cmd = FD_YUCACL_CTL_CMD_ENABLE, .enable = (ulong)enable };
}

static fd_yucacl_ctl_req_t
ctl_builder( ulong idx,
             srv_t const * b ) {
  fd_yucacl_ctl_req_t req = { .cmd = FD_YUCACL_CTL_CMD_BUILDER, .builder = idx,
                              .ip4 = b->addr.sin_addr.s_addr, .port = b->addr.sin_port };
  fd_cstr_printf( req.url, sizeof(req.url), NULL, "localhost:%hu", fd_ushort_bswap( b->addr.sin_port ) );
  fd_cstr_ncpy( req.host, "localhost", sizeof(req.host) );
  return req;
}

#define DISCONNECT( r ) ctx->metrics.disconnect_reason[ FD_METRICS_ENUM_YUCACL_DISCONNECT_V_##r##_IDX ]
#define RESULT_STALE    ctx->metrics.result_dropped[ FD_METRICS_ENUM_YUCACL_RESULT_DROP_V_STALE_IDX ]

static ulong
batch_rx_cnt( void ) {
  ulong n = 0UL;
  for( ulong i=0UL; i<FD_METRICS_ENUM_YUCACL_BATCH_RX_CNT; i++ ) n += ctx->metrics.batch_rx[ i ];
  return n;
}

/* Observability ***********************************************************/

static ulong
hist_cnt( fd_histf_t * h ) {
  ulong n = 0UL;
  for( ulong i=0UL; i<FD_HISTF_BUCKET_CNT; i++ ) n += fd_histf_cnt( h, i );
  return n;
}

#define TR_UP   FD_METRICS_ENUM_YUCACL_TRANSITION_V_UP_IDX
#define TR_DOWN FD_METRICS_ENUM_YUCACL_TRANSITION_V_DOWN_IDX

/* keep_alive has b send a BuilderHeartBeat, and answer a config poll
   in flight, so a session stays healthy while the test's clock runs */

static void
keep_alive( srv_t * b ) {
  srv_send( b, 0, 0U );
  RUN_FOR( 64UL );
  if( session_of( b )->config_wait ) {
    srv_config( b, 9001U );
    RUN_UNTIL( !session_of( b )->config_wait );
  }
}

/* close_all forgets the client's connections and the builders' */

static void
close_all( void ) {
  for( ulong i=0UL; i<FD_YUCACL_SESSION_MAX; i++ ) {
    if( i<ctx->session_cnt && ctx->session[ i ].tcp_sock>=0 ) FD_TEST( !close( ctx->session[ i ].tcp_sock ) );
    ctx->session[ i ].tcp_sock = -1;
    srv_reset( &srvs[ i ] );
  }
}

/* The session's own metrics against one builder: the transitions, the
   heartbeats either way, Ping to Pong, the HTTP/2 PING round trip, and
   the warning while no session is healthy */

static void
test_session_metrics( void ) {
  srv_t * b0 = &srvs[ 0 ];
  close_all();
  client_new( 1UL );
  b0->standby = 0;
  fd_yucacl_session_t * sess = session_of( b0 );

  /* No session: the warning 30 s into it, and every 30 s while none */
  long t = test_now;
  FD_TEST( !fd_yucacl_no_session_log( ctx, t ) && ctx->no_session_ts==t );
  FD_TEST( !fd_yucacl_no_session_log( ctx, t+FD_YUCACL_NO_SESSION_LOG_NS-1L ) );
  FD_TEST(  fd_yucacl_no_session_log( ctx, t+FD_YUCACL_NO_SESSION_LOG_NS    ) );
  FD_TEST( !fd_yucacl_no_session_log( ctx, t+2L*FD_YUCACL_NO_SESSION_LOG_NS-1L ) );
  FD_TEST(  fd_yucacl_no_session_log( ctx, t+2L*FD_YUCACL_NO_SESSION_LOG_NS    ) );

  long connect_ts = test_now;
  connect_session( b0 );
  FD_TEST( sess->keepalive->interval==FD_YUCACL_PING_NS && !sess->keepalive->inflight && !sess->rtt->is_rtt_valid );
  prove( b0 );
  FD_TEST( !ctx->metrics.stream_transition[ TR_UP ] && !ctx->metrics.heartbeat_rx );
  go_live( b0 );
  RUN_UNTIL( ctx->active_idx==0UL );
  FD_TEST( ctx->metrics.stream_transition [ TR_UP ]==1UL && !ctx->metrics.stream_transition [ TR_DOWN ] );
  FD_TEST( ctx->metrics.healthy_transition[ TR_UP ]==1UL && !ctx->metrics.healthy_transition[ TR_DOWN ] );
  FD_TEST( ctx->metrics.heartbeat_rx==1UL && hist_cnt( ctx->metrics.heartbeat_delta[ 0 ] )==1UL );
  FD_TEST( HB_OK==1UL && !ctx->metrics.heartbeat_tx[ FD_METRICS_ENUM_YUCACL_OUTCOME_V_FAIL_IDX ] );

  /* The gauges: healthy, the scheduler stream and both bundle streams
     open, the gRPC traffic, the leader state */
  RUN_UNTIL( sess->bundle_stream[ 0 ] && sess->bundle_stream[ 1 ] );
  fd_yucacl_leader_state_t ls7 = { .slot = 7UL, .slot_end_ns = test_now+400000000L };
  pack_state( &ls7 );
  fd_yucacl_metrics_write( ctx );
  FD_TEST( FD_MGAUGE_GET( YUCACL, HEALTHY )==1UL && FD_MCNT_GET( YUCACL, HEALTHY_TRANSITION_UP )==1UL );
  FD_TEST( FD_MCNT_GET( YUCACL, STREAM_TRANSITION_UP )==1UL && FD_MCNT_GET( YUCACL, HEARTBEAT_RX )==1UL );
  FD_TEST( FD_MGAUGE_GET( YUCACL, GRPC_STREAM_ACTIVE )==3UL );
  FD_TEST( FD_MGAUGE_GET( YUCACL, BUNDLE_STREAM_ACTIVE_STREAM0 )==1UL && FD_MGAUGE_GET( YUCACL, BUNDLE_STREAM_ACTIVE_STREAM1 )==1UL &&
           !FD_MGAUGE_GET( YUCACL, BUNDLE_STREAM_ACTIVE_STREAM2 ) );
  FD_TEST( FD_MCNT_GET( YUCACL, GRPC_REQUEST_SENT )>=5UL ); /* the challenge, the stream, the config, two bundle streams */
  FD_TEST( FD_MCNT_GET( YUCACL, GRPC_BYTES_TX )==ctx->session[ 0 ].grpc_metrics->stream_chunks_tx_bytes && FD_MCNT_GET( YUCACL, GRPC_BYTES_TX )>0UL );
  FD_TEST( FD_MCNT_GET( YUCACL, GRPC_BYTES_RX )==ctx->session[ 0 ].grpc_metrics->stream_chunks_rx_bytes && FD_MCNT_GET( YUCACL, GRPC_BYTES_RX )>0UL );
  FD_TEST( FD_MCNT_GET( YUCACL, GRPC_CHUNK_RX )>0UL );
  FD_TEST( FD_MGAUGE_GET( YUCACL, LEADER_STATE_SLOT )==7UL &&
           FD_MGAUGE_GET( YUCACL, LEADER_STATE_SLOT_END_NANOS )==(ulong)ls7.slot_end_ns );
  FD_TEST( FD_MGAUGE_GET( YUCACL, CURRENT_SLOT_INGRESS_NO_INGRESS )==1UL && !FD_MGAUGE_GET( YUCACL, CURRENT_SLOT_INGRESS_BEFORE_END ) );
  FD_TEST( !FD_MGAUGE_GET( YUCACL, RTT_VALID_PRIMARY ) && !FD_MGAUGE_GET( YUCACL, TXN_PENDING ) );

  /* A healthy session ends the stretch: no warning, and the next one
     only 30 s into the next stretch */
  FD_TEST( !fd_yucacl_no_session_log( ctx, test_now+3L*FD_YUCACL_NO_SESSION_LOG_NS ) && !ctx->no_session_ts );

  /* A BuilderHeartBeat sent 2 ms before it arrives */
  ulong sum = fd_histf_sum( ctx->metrics.heartbeat_delta[ 0 ] );
  yuca_api_SchedulerResponse hb = yuca_api_SchedulerResponse_init_zero;
  hb.which_versioned_msg                                      = yuca_api_SchedulerResponse_v0_tag;
  hb.versioned_msg.v0.which_resp                              = yuca_api_SchedulerResponseV0_heart_beat_tag;
  hb.versioned_msg.v0.resp.heart_beat.time_sent_microseconds = (ulong)( test_now-2000000L )/1000UL;
  srv_message( b0, b0->call[ METHOD_STREAM ], &yuca_api_SchedulerResponse_msg, &hb );
  RUN_UNTIL( ctx->metrics.heartbeat_rx==2UL );
  FD_TEST( hist_cnt( ctx->metrics.heartbeat_delta[ 0 ] )==2UL );
  ulong delta = fd_histf_sum( ctx->metrics.heartbeat_delta[ 0 ] )-sum;
  FD_TEST( delta>=2000000UL && delta<2001000UL );

  /* Ping to Pong: answered in the step that read it, its delay measured
     from the Ping's arrival to the Pong, with a clock that moves 1 us at
     each read (the step reads it before the socket, the Ping's callback
     after) */
  srv_send( b0, 1, 5U );
  test_clock_step = 1000L;
  RUN_UNTIL( ctx->metrics.pong_tx[ FD_METRICS_ENUM_YUCACL_OUTCOME_V_OK_IDX ]==1UL );
  test_clock_step = 0L;
  FD_TEST( hist_cnt( ctx->metrics.pong_delay )==1UL && fd_histf_sum( ctx->metrics.pong_delay )>0UL );
  FD_TEST( !ctx->metrics.pong_tx[ FD_METRICS_ENUM_YUCACL_OUTCOME_V_FAIL_IDX ] );

  /* The PING: due [2.5,5) s after the connect, and in the deadline */
  long due = sess->keepalive->ts_next_tx;
  FD_TEST( due>=connect_ts+FD_YUCACL_PING_NS/2L && due<connect_ts+FD_YUCACL_PING_NS );
  FD_TEST( fd_yucacl_client_next_deadline( ctx, test_now )<=due );
  advance( due-1L-test_now );
  keep_alive( b0 );
  FD_TEST( !b0->ping_rx );
  advance( 1L );
  RUN_UNTIL( b0->ping_rx==1UL );
  FD_TEST( sess->keepalive->inflight && sess->keepalive->ts_last_tx==due );

  /* Acknowledged 3 ms later: the round trip */
  advance( 3000000L );
  srv_frame( b0, FD_H2_FRAME_TYPE_PING, FD_H2_FLAG_ACK, 0U, &b0->ping_payload, 8UL );
  RUN_UNTIL( ctx->metrics.ping_acked[ 0 ]==1UL );
  FD_TEST( !sess->keepalive->inflight && sess->rtt->is_rtt_valid );
  FD_TEST( sess->rtt->latest_rtt==3e6f && sess->rtt->smoothed_rtt==3e6f && sess->rtt->var_rtt==1.5e6f );
  fd_yucacl_metrics_write( ctx );
  FD_TEST( FD_MGAUGE_GET( YUCACL, RTT_SAMPLE_NANOS_PRIMARY   )==3000000UL && FD_MGAUGE_GET( YUCACL, RTT_SMOOTHED_NANOS_PRIMARY )==3000000UL );
  FD_TEST( FD_MGAUGE_GET( YUCACL, RTT_DEVIATION_NANOS_PRIMARY )==1500000UL && FD_MGAUGE_GET( YUCACL, RTT_VALID_PRIMARY )==1UL );
  FD_TEST( FD_MCNT_GET( YUCACL, PING_ACKED_PRIMARY )==1UL && !FD_MGAUGE_GET( YUCACL, RTT_VALID_SECONDARY ) );
  FD_TEST( FD_MCNT_GET( YUCACL, PONG_TX_OK )==1UL && FD_MHIST_SUM( YUCACL, HEARTBEAT_ARRIVAL_DELTA_PRIMARY_NANOS )==fd_histf_sum( ctx->metrics.heartbeat_delta[ 0 ] ) );

  /* The next one goes [2.5,5) s after the last; unacknowledged, no other
     goes, and the session stays */
  due = sess->keepalive->ts_next_tx;
  FD_TEST( due>=sess->keepalive->ts_last_tx+FD_YUCACL_PING_NS/2L && due<sess->keepalive->ts_last_tx+FD_YUCACL_PING_NS );
  advance( due-test_now );
  keep_alive( b0 );
  RUN_UNTIL( b0->ping_rx==2UL );
  for( ulong k=0UL; k<4UL; k++ ) { advance( 3000000000L ); keep_alive( b0 ); }
  FD_TEST( b0->ping_rx==2UL && sess->keepalive->inflight && state( b0 )==FD_YUCACL_STATE_HEALTHY );
  FD_TEST( ctx->metrics.ping_acked[ 0 ]==1UL && sess->rtt->latest_rtt==3e6f );

  /* The builder goes away: both transitions down, the RTT forgotten
     with the connection */
  srv_reset( b0 );
  RUN_UNTIL( sess->tcp_sock<0 );
  FD_TEST( ctx->metrics.stream_transition [ TR_DOWN ]==1UL );
  FD_TEST( ctx->metrics.healthy_transition[ TR_DOWN ]==1UL );
  fd_yucacl_metrics_write( ctx );
  FD_TEST( !FD_MGAUGE_GET( YUCACL, HEALTHY ) && !FD_MGAUGE_GET( YUCACL, RTT_VALID_PRIMARY ) && !FD_MGAUGE_GET( YUCACL, GRPC_STREAM_ACTIVE ) );
  FD_TEST( !FD_MGAUGE_GET( YUCACL, BUNDLE_STREAM_ACTIVE_STREAM0 ) );
  connect_session( b0 );
  FD_TEST( !sess->rtt->is_rtt_valid && !sess->keepalive->inflight && sess->keepalive->ts_next_tx>test_now );
  close_all();
}

/* t_results_flood owes the session's builder one result more than its
   queue holds */

#define RESULT_DROP( r ) ctx->metrics.result_dropped[ FD_METRICS_ENUM_YUCACL_RESULT_DROP_V_##r##_IDX ]

static void
t_results( ushort gen,
           uint   seq0,
           ulong  cnt ) {
  for( ulong s=0UL; s<cnt; s++ ) {
    fd_yucacl_result_t r = fd_yucacl_result_sched_err( seq0+(uint)s, gen, 500UL, 1, yuca_types_SchedulingError_CONTAINER_FULL );
    fd_yucacl_result_enqueue( ctx, &r );
  }
}

static void
t_results_flood( fd_yucacl_session_t * sess,
                 uint                  seq0 ) {
  t_results( sess->scheduler_gen, seq0, FD_YUCACL_RESULT_MAX+1UL );
}

/* A result owed to the builder dropped while its scheduler stream is
   open closes the session, as any reconnect would end it on the
   builder's side; dropped while it reconnects, it is only counted.
   Any close takes the queued results with it: they only answer
   batches of their own connection. */

static void
test_result_dropped( void ) {
  srv_t * b0 = &srvs[ 0 ];
  close_all();
  client_new( 1UL );
  b0->standby = 0;
  fd_yucacl_session_t * sess = session_of( b0 );
  connect_session( b0 );
  prove( b0 );
  go_live( b0 );
  RUN_UNTIL( ctx->active_idx==0UL );

  ulong msg_ok = ctx->metrics.result_msg[ FD_METRICS_ENUM_YUCACL_OUTCOME_V_OK_IDX ];
  t_results_flood( sess, 4000U );
  FD_TEST( RESULT_DROP( QUEUE_FULL )==1UL && sess->result_cnt==FD_YUCACL_RESULT_MAX );
  RUN_UNTIL( DISCONNECT( RESULT_DROPPED )==1UL );
  FD_TEST( sess->tcp_sock<0 && !sess->live && !sess->stream && ctx->active_idx==ULONG_MAX );
  FD_TEST( !sess->result_cnt && RESULT_DROP( SESSION_CLOSED )==FD_YUCACL_RESULT_MAX );
  FD_TEST( ctx->metrics.result_msg[ FD_METRICS_ENUM_YUCACL_OUTCOME_V_OK_IDX ]==msg_ok ); /* none sent first */

  /* Any close takes the queued results with it: here a broken
     connection, before it sent them */
  connect_session( b0 );
  prove( b0 );
  go_live( b0 );
  RUN_UNTIL( ctx->active_idx==0UL );
  RUN_UNTIL( !sess->result_cnt );
  ulong closed = RESULT_DROP( SESSION_CLOSED );
  for( uint s=0U; s<10U; s++ ) {
    fd_yucacl_result_t r = fd_yucacl_result_sched_err( 5000U+s, sess->scheduler_gen, 500UL, 1, yuca_types_SchedulingError_CONTAINER_FULL );
    fd_yucacl_result_enqueue( ctx, &r );
  }
  ulong  io      = DISCONNECT( IO );
  ushort old_gen = sess->scheduler_gen;
  fd_yucacl_fail( sess, FD_METRICS_ENUM_YUCACL_DISCONNECT_V_IO_IDX );
  RUN_UNTIL( DISCONNECT( IO )==io+1UL );
  FD_TEST( !sess->result_cnt && RESULT_DROP( SESSION_CLOSED )==closed+10UL );

  /* The closed connection's results are over: the session has a new
     generation, so those that come while it reconnects, or later, of the
     old connection's batches are dropped (Stale), never queued for the
     next connection */
  FD_TEST( sess->scheduler_gen!=old_gen );
  ulong stale = RESULT_STALE;
  t_results( old_gen, 7000U, FD_YUCACL_RESULT_MAX+1UL );
  FD_TEST( !sess->result_cnt && RESULT_STALE==stale+FD_YUCACL_RESULT_MAX+1UL && RESULT_DROP( QUEUE_FULL )==1UL );
  RUN_FOR( 64UL );
  FD_TEST( DISCONNECT( RESULT_DROPPED )==1UL && sess->reset_reason<0 );

  /* Live again with a full queue: only its own generation's frags are
     held back, an older one's goes through (to be dropped) */
  connect_session( b0 );
  prove( b0 );
  go_live( b0 );
  RUN_UNTIL( ctx->active_idx==0UL );
  t_results( sess->scheduler_gen, 9000U, FD_YUCACL_RESULT_MAX );
  FD_TEST( sess->result_cnt==FD_YUCACL_RESULT_MAX );
  FD_TEST( fd_yucacl_result_hold( ctx, 0UL, 1UL, sess->scheduler_gen )==-1 );
  FD_TEST( !fd_yucacl_result_hold( ctx, 0UL, 2UL, old_gen ) );
  close_all();
}

/* A PING due before the HTTP/2 handshake is done is skipped to the
   next: its deadline never stays in the past (the tile would step
   without end) */

static void
test_ping_before_handshake( void ) {
  srv_t * b0 = &srvs[ 0 ];
  close_all();
  client_new( 1UL );
  fd_yucacl_session_t * sess = session_of( b0 );
  RUN_UNTIL( srv_accept( b0 ) );
  RUN_UNTIL( b0->preface );
  long due = sess->keepalive->ts_next_tx;
  advance( due-test_now );
  RUN_FOR( 64UL );
  FD_TEST( state( b0 )==FD_YUCACL_STATE_CONNECTING && !b0->ping_rx );
  FD_TEST( fd_yucacl_client_next_deadline( ctx, test_now )>test_now );
  FD_TEST( sess->keepalive->ts_next_tx>=test_now+FD_YUCACL_PING_NS/2L && !sess->keepalive->inflight );
  close_all();
}

/* The slots' ingress (fd_yucacl_ingress.c) */

static void
test_ingress( void ) {
  close_all();
  client_new( 1UL );
  long t  = test_now;
  long ms = 1000000L;
  ulong * txn     = ctx->metrics.slot_ingress_txn;
  ulong * ingress = ctx->metrics.slot_ingress;
  ulong * healthy = ctx->metrics.healthy_slot;
#define SE( v ) FD_METRICS_ENUM_YUCACL_SLOT_END_V_##v##_IDX
#define SI( v ) FD_METRICS_ENUM_YUCACL_SLOT_INGRESS_V_##v##_IDX
#define HS( v ) FD_METRICS_ENUM_YUCACL_HEALTHY_SLOT_V_##v##_IDX
#define CI( v ) FD_METRICS_ENUM_YUCACL_CURRENT_INGRESS_V_##v##_IDX

  FD_TEST( fd_yucacl_ingress_current( ctx )==CI( NO_INGRESS ) );
  fd_yucacl_ingress_leader( ctx, 16UL, t+400L*ms,  1 );
  fd_yucacl_ingress_leader( ctx, 17UL, t+800L*ms,  1 );
  fd_yucacl_ingress_leader( ctx, 18UL, t+1200L*ms, 0 );
  fd_yucacl_ingress_leader( ctx, 19UL, t+1100L*ms, 1 );
  ctx->leader_state = (fd_yucacl_leader_state_t){ .slot = 16UL, .slot_end_ns = t+400L*ms };
  FD_TEST( fd_yucacl_ingress_current( ctx )==CI( NO_INGRESS ) );

  fd_yucacl_ingress_batch( ctx, 16UL, t+100L*ms,  2UL ); /* by the end of 16 */
  fd_yucacl_ingress_batch( ctx, 16UL, t+500L*ms,  1UL ); /* past it, not the first */
  fd_yucacl_ingress_batch( ctx, 17UL, t+900L*ms,  3UL ); /* the first for 17, past its end */
  fd_yucacl_ingress_batch( ctx, 30UL, t+300L*ms,  1UL ); /* no leader state for 30 */
  FD_TEST( txn[ SE( BEFORE_END ) ]==2UL && txn[ SE( AFTER_END ) ]==4UL && txn[ SE( UNKNOWN ) ]==1UL );
  FD_TEST( fd_yucacl_ingress_current( ctx )==CI( BEFORE_END ) );
  ctx->leader_state.slot = 17UL; FD_TEST( fd_yucacl_ingress_current( ctx )==CI( AFTER_END        ) );
  ctx->leader_state.slot = 30UL; FD_TEST( fd_yucacl_ingress_current( ctx )==CI( SLOT_END_UNKNOWN ) );
  ctx->leader_state.slot = 18UL; FD_TEST( fd_yucacl_ingress_current( ctx )==CI( NO_INGRESS       ) );
  ctx->leader_state.slot = 46UL; FD_TEST( fd_yucacl_ingress_current( ctx )==CI( NO_INGRESS       ) ); /* 30's entry, not 46's */

  /* A slot a builder owned to its end counts whether a batch came by
     its end: 16, disowned as it ended, before the poll, was owned to
     its end; 19, owned, got none.  One disowned before its end (17, a
     switch) or never owned (18, opened with the block pack's) does not
     count, whatever the sessions are now */
  ctx->active_idx = 0UL;
  fd_yucacl_ingress_disown( ctx, 16UL, t+400L*ms );
  fd_yucacl_ingress_disown( ctx, 17UL, t+800L*ms-1L );
  fd_yucacl_ingress_disown( ctx, 20UL, t ); /* no entry: nothing */
  fd_yucacl_ingress_poll( ctx, t+400L*ms-1L );
  FD_TEST( !healthy[ HS( FRESH_WORK ) ] && !healthy[ HS( NO_FRESH_WORK ) ] );
  fd_yucacl_ingress_poll( ctx, t+400L*ms );
  FD_TEST( healthy[ HS( FRESH_WORK ) ]==1UL && !healthy[ HS( NO_FRESH_WORK ) ] );
  FD_TEST( hist_cnt( ctx->metrics.ingress_lead )==1UL && fd_histf_sum( ctx->metrics.ingress_lead )==(ulong)( 300L*ms ) ); /* 16's last by its end */
  fd_yucacl_ingress_poll( ctx, t+400L*ms );
  FD_TEST( healthy[ HS( FRESH_WORK ) ]==1UL );
  fd_yucacl_ingress_poll( ctx, t+800L*ms );
  FD_TEST( healthy[ HS( FRESH_WORK ) ]==1UL && !healthy[ HS( NO_FRESH_WORK ) ] );
  fd_yucacl_ingress_poll( ctx, t+1100L*ms );
  FD_TEST( healthy[ HS( FRESH_WORK ) ]==1UL && healthy[ HS( NO_FRESH_WORK ) ]==1UL );
  fd_yucacl_ingress_poll( ctx, t+1200L*ms );
  FD_TEST( healthy[ HS( FRESH_WORK ) ]==1UL && healthy[ HS( NO_FRESH_WORK ) ]==1UL );
  FD_TEST( !ingress[ SI( NO_INGRESS ) ] && !ingress[ SI( FIRST_BEFORE_END ) ] && !ingress[ SI( FIRST_AFTER_END ) ] && !ingress[ SI( UNKNOWN_SLOT_END ) ] );

  /* Each slot counted 1 s after its end, or after its first batch if
     its end is unknown */
  fd_yucacl_ingress_poll( ctx, t+1300L*ms-1L );
  FD_TEST( !ingress[ SI( UNKNOWN_SLOT_END ) ] );
  fd_yucacl_ingress_poll( ctx, t+1300L*ms );
  FD_TEST( ingress[ SI( UNKNOWN_SLOT_END ) ]==1UL );
  fd_yucacl_ingress_poll( ctx, t+1400L*ms );
  FD_TEST( ingress[ SI( FIRST_BEFORE_END ) ]==1UL );
  fd_yucacl_ingress_poll( ctx, t+1800L*ms );
  FD_TEST( ingress[ SI( FIRST_AFTER_END ) ]==1UL );
  fd_yucacl_ingress_poll( ctx, t+2200L*ms );
  FD_TEST( ingress[ SI( NO_INGRESS ) ]==2UL );
  fd_yucacl_ingress_poll( ctx, t+9000L*ms );
  FD_TEST( ingress[ SI( NO_INGRESS ) ]==2UL && ingress[ SI( FIRST_BEFORE_END ) ]==1UL &&
           ingress[ SI( FIRST_AFTER_END ) ]==1UL && ingress[ SI( UNKNOWN_SLOT_END ) ]==1UL );

  /* A late batch for a counted slot counts its transactions only, and a
     leader state for it changes nothing */
  fd_yucacl_ingress_batch( ctx, 16UL, t+2300L*ms, 4UL );
  fd_yucacl_ingress_leader( ctx, 16UL, t+9999L*ms, 1 );
  FD_TEST( txn[ SE( AFTER_END ) ]==8UL && ingress[ SI( FIRST_BEFORE_END ) ]==1UL );
  fd_yucacl_ingress_poll( ctx, t+20000L*ms );
  FD_TEST( ingress[ SI( FIRST_BEFORE_END ) ]==1UL );

  /* A slot that takes the entry of one not counted yet counts it */
  fd_yucacl_ingress_leader( ctx, 24UL, t+3000L*ms, 1 ); /* 16's entry, counted */
  FD_TEST( ingress[ SI( NO_INGRESS ) ]==2UL );
  fd_yucacl_ingress_leader( ctx, 32UL, t+3400L*ms, 1 ); /* 24's, not counted */
  FD_TEST( ingress[ SI( NO_INGRESS ) ]==3UL );

  /* No slot: nothing */
  fd_yucacl_ingress_leader( ctx, ULONG_MAX, t, 1 );
  fd_yucacl_ingress_batch ( ctx, ULONG_MAX, t, 1UL );
  FD_TEST( txn[ SE( BEFORE_END ) ]==2UL && txn[ SE( AFTER_END ) ]==8UL && txn[ SE( UNKNOWN ) ]==1UL );

  /* The last batch that came by the end of a slot a builder owned to
     its end, against that end: one sample for the slot, the one 1 ms
     before it, not the one after */
  FD_TEST( hist_cnt( ctx->metrics.ingress_lead )==1UL ); /* 19 got none */
  ulong lead_sum = fd_histf_sum( ctx->metrics.ingress_lead );
  long  end41    = t+5000L*ms;
  fd_yucacl_ingress_leader( ctx, 41UL, end41, 1 );
  fd_yucacl_ingress_batch( ctx, 41UL, end41-5L*ms, 1UL );
  fd_yucacl_ingress_batch( ctx, 41UL, end41-1L*ms, 1UL );
  fd_yucacl_ingress_batch( ctx, 41UL, end41+1L*ms, 1UL );
  fd_yucacl_ingress_poll( ctx, end41 );
  fd_yucacl_ingress_poll( ctx, end41+2L*ms );
  FD_TEST( hist_cnt( ctx->metrics.ingress_lead )==2UL && fd_histf_sum( ctx->metrics.ingress_lead )==lead_sum+(ulong)ms );

  /* A later leader state that moves the end before the last batch: 0 */
  long end42 = t+6000L*ms;
  fd_yucacl_ingress_leader( ctx, 42UL, end42, 1 );
  fd_yucacl_ingress_batch( ctx, 42UL, end42-1L*ms, 1UL );
  fd_yucacl_ingress_leader( ctx, 42UL, end42-2L*ms, 1 );
  fd_yucacl_ingress_poll( ctx, end42 );
  FD_TEST( hist_cnt( ctx->metrics.ingress_lead )==3UL && fd_histf_sum( ctx->metrics.ingress_lead )==lead_sum+(ulong)ms );
  ctx->active_idx = ULONG_MAX;
  close_all();
#undef SE
#undef SI
#undef HS
#undef CI
}

/* The transport's metrics against two builders, on a clock that starts
   at the wallclock, as the kernel's receive timestamps: the
   BuilderHeartBeats by session, the kernel timestamp of a read to the
   step that read it and of a batch's read to the batch handled, each
   connection's TCP_INFO, and the delay of a leader slot's first
   leader state. */

static void
test_transport_metrics( void ) {
  srv_t * b0 = &srvs[ 0 ];
  srv_t * b1 = &srvs[ 1 ];
  long    ms = 1000000L;
  close_all();
  test_now = fd_log_wallclock();
  client_new( 2UL );
  b0->standby = 0;
  b1->standby = 1;
  connect_session( b0 );
  prove( b0 );
  go_live( b0 );
  connect_session( b1 );
  prove( b1 );
  go_live( b1 );
  RUN_UNTIL( ctx->active_idx==0UL );

  /* The heartbeats, by the session they came on */
  srv_send( b0, 0, 0U );
  srv_send( b0, 0, 0U );
  srv_send( b1, 0, 0U );
  RUN_UNTIL( ctx->metrics.heartbeat_rx==5UL );
  FD_TEST( hist_cnt( ctx->metrics.heartbeat_delta[ 0 ] )==3UL && hist_cnt( ctx->metrics.heartbeat_delta[ 1 ] )==2UL );

  /* A heartbeat read by a step that starts 2 ms after it was sent: the
     wait from the kernel's timestamp, taken on loopback while send()
     runs.  A read that also took what the fake builder wrote since
     (a WINDOW_UPDATE or an ACK, at the real clock) waits less, down to
     the step's clock less the real one once the heartbeat is in. */
  FD_TEST( hist_cnt( ctx->metrics.rx_wake )>=5UL ); /* each read that took data */
  ulong wake_cnt = hist_cnt( ctx->metrics.rx_wake );
  ulong wake_sum = fd_histf_sum( ctx->metrics.rx_wake );
  long  sent0    = fd_log_wallclock();
  srv_send( b0, 0, 0U );
  long  sent1    = fd_log_wallclock();
  test_now = sent1+2L*ms;
  RUN_UNTIL( ctx->metrics.heartbeat_rx==6UL );
  long  done     = fd_log_wallclock();
  ulong wake_new = hist_cnt( ctx->metrics.rx_wake )-wake_cnt; /* the fake builder writes a frame's header and payload apart */
  ulong wake     = fd_histf_sum( ctx->metrics.rx_wake )-wake_sum;
  FD_TEST( wake_new>=1UL );
  FD_TEST( wake>=wake_new*(ulong)fd_long_max( test_now-done, 0L ) );
  FD_TEST( wake<=wake_new*(ulong)( 2L*ms+sent1-sent0 ) );
  FD_TEST( done-sent1>ms/2L || wake>=wake_new*(ulong)( 2L*ms-ms/2L ) ); /* a quick run: 2 ms each */

  /* A batch handled 3 ms after it was sent */
  FD_TEST( !hist_cnt( ctx->metrics.batch_rx_kernel ) );
  tbatch_t * tb1 = tb_add( 1U, 5UL, 0 );
  tb_txn( tb1, 1UL );
  sent0 = fd_log_wallclock();
  srv_batches( b0 );
  sent1 = fd_log_wallclock();
  test_now = sent1+3L*ms;
  RUN_UNTIL( ctx->metrics.batch_msg_rx==1UL );
  FD_TEST( hist_cnt( ctx->metrics.batch_rx_kernel )==1UL );
  FD_TEST( fd_histf_sum( ctx->metrics.batch_rx_kernel )>=(ulong)( 3L*ms-ms/2L ) && fd_histf_sum( ctx->metrics.batch_rx_kernel )<=(ulong)( 3L*ms+sent1-sent0 ) );

  /* TCP_INFO of both connections, then 0 for the one that closed */
  fd_yucacl_metrics_write( ctx );
  for( ulong i=0UL; i<2UL; i++ ) {
    ulong rtt     = fd_metrics_tl[ MIDX( GAUGE, YUCACL, TCP_RTT_NANOS_PRIMARY     )+i ];
    ulong min_rtt = fd_metrics_tl[ MIDX( GAUGE, YUCACL, TCP_MIN_RTT_NANOS_PRIMARY )+i ];
    FD_TEST( rtt>0UL && min_rtt>0UL && min_rtt<=rtt && fd_metrics_tl[ MIDX( GAUGE, YUCACL, TCP_CWND_COUNT_PRIMARY )+i ]>0UL );
  }
  srv_reset( b1 );
  RUN_UNTIL( ctx->session[ 1 ].tcp_sock<0 );
  fd_yucacl_metrics_write( ctx );
  FD_TEST( !FD_MGAUGE_GET( YUCACL, TCP_RTT_NANOS_SECONDARY ) && !FD_MGAUGE_GET( YUCACL, TCP_MIN_RTT_NANOS_SECONDARY ) );
  FD_TEST( !FD_MGAUGE_GET( YUCACL, TCP_CWND_COUNT_SECONDARY ) && !FD_MGAUGE_GET( YUCACL, TCP_RETRANSMIT_COUNT_SECONDARY ) );
  FD_TEST( FD_MGAUGE_GET( YUCACL, TCP_RTT_NANOS_PRIMARY )>0UL );

  /* A leader slot's first state, published 1e6 ticks ago, written at
     once: one sample of at least that; the slot's later states, and a
     slot no builder owns, none */
  ulong ls_sent = ls_cnt( LS_SENT );
  fd_yucacl_leader_state_t ls = { .slot = 900UL, .slot_end_ns = test_now+400L*ms, .owned = 1, .ownership_gen = ctx->ownership_gen };
  fd_yucacl_client_leader_state( ctx, &ls, fd_tickcount()-1000000L );
  FD_TEST( ls_cnt( LS_SENT )==ls_sent+1UL );
  FD_TEST( hist_cnt( ctx->metrics.leader_state_delay )==1UL && fd_histf_sum( ctx->metrics.leader_state_delay )>=1000000UL );
  ls.slot_cu_budget_remaining = 7U;
  fd_yucacl_client_leader_state( ctx, &ls, fd_tickcount() );
  RUN_UNTIL( ls_cnt( LS_SENT )==ls_sent+2UL );
  fd_yucacl_leader_state_t ls_pack = { .slot = 901UL, .slot_end_ns = test_now+800L*ms };
  fd_yucacl_client_leader_state( ctx, &ls_pack, fd_tickcount() );
  FD_TEST( !ctx->leader_owned && hist_cnt( ctx->metrics.leader_state_delay )==1UL );
  fd_yucacl_metrics_write( ctx );
  FD_TEST( FD_MHIST_SUM( YUCACL, LEADER_STATE_DELAY_NANOS )==fd_histf_sum( ctx->metrics.leader_state_delay ) );
  close_all();
}

/* No builder takes the block before the block engine reported a block
   builder, which pack's tip crank names: healthy, the session is not
   active (warned once), a slot is no builder's, a batch is refused, the
   block stays pack's.  Once reported (the housekeeping notices it and
   steps), the session is active and builds from the next leader slot,
   and stays so when the block engine goes away: its last report stays
   in use, past its validity, unreadable or not.  Without the bundle
   tile no report comes and none is waited for (pack has no tip crank):
   the session is active at once, unwarned, and builds from the next
   leader slot. */

static void
test_block_builder( void ) {
  srv_t * b0 = &srvs[ 0 ];
  close_all();
  client_new( 1UL );
  memset( test_fee, 0, sizeof(test_fee) ); /* none reported yet */
  fanout_new();
  block_new();
  b0->standby = 0;
  connect_session( b0 );
  prove( b0 );
  go_live( b0 );
  RUN_FOR( 64UL );
  FD_TEST( state( b0 )==FD_YUCACL_STATE_HEALTHY && ctx->active_idx==ULONG_MAX );
  FD_TEST( !ctx->block_builder && ctx->block_builder_warned && !ctx->metrics.healthy_transition[ TR_UP ] );
  FD_TEST( tile_credit( 1 )==0 && !blk_status && !ctx->metrics.takeover );
  fd_yucacl_metrics_write( ctx );
  FD_TEST( !FD_MGAUGE_GET( YUCACL, HEALTHY ) && !FD_MGAUGE_GET( YUCACL, BLOCK_OWNED ) && !FD_MGAUGE_GET( YUCACL, BLOCK_BUILDER_REPORTED ) );

  yuca_types_LeaderState got;
  fd_yucacl_leader_state_t ls600 = { .slot = 600UL, .slot_end_ns = test_now + 400000000L };
  pack_state( &ls600 );
  tbatch_t * tbb = tb_add( 1U, 600UL, 1 ); tb_txn( tbb, 100UL );
  srv_batches( b0 );
  ulong n;
  RUN_UNTIL( (n = srv_results( b0 )) );
  FD_TEST( n==1UL && tres[ 0 ].seq_id==1U && tres[ 0 ].nc.reason.scheduling_error==yuca_types_SchedulingError_OUTSIDE_LEADER_SLOT );
  FD_TEST( BATCH_RX( NOT_ACTIVE )==1UL && !ctx->pending_cnt );
  FD_TEST( !srv_leader_states( b0, &got ) && ls_cnt( LS_NOT_OWNED )==1UL );

  /* The report: noticed by the housekeeping, active at the next step;
     slot 600, under way, stays no builder's, 601 is the builder's */
  fee_report();
  ctx->next_step_deadline = LONG_MAX;
  fd_yucacl_client_housekeeping( ctx );
  FD_TEST( ctx->block_builder && !ctx->next_step_deadline );
  RUN_UNTIL( ctx->active_idx==0UL );
  FD_TEST( tile_credit( 0 ) && !blk_status );
  FD_TEST( !tile_credit( 1 ) && blk_status==FD_YUCACL_STATUS_OVERRIDE_ACTIVE && ctx->metrics.takeover==1UL );
  ls600.slot_cu_budget_remaining = 100U;
  pack_state( &ls600 );
  RUN_FOR( 64UL );
  FD_TEST( !srv_leader_states( b0, &got ) && ls_cnt( LS_NOT_OWNED )==2UL );
  fd_yucacl_leader_state_t ls601 = { .slot = 601UL, .slot_end_ns = test_now + 400000000L };
  pack_state( &ls601 );
  RUN_UNTIL( srv_leader_states( b0, &got )==1UL );
  FD_TEST( got.slot==601UL && ls_cnt( LS_SENT )==1UL );

  /* The block engine goes away: its report past its validity, then torn
     for good; the builder stays active */
  static uchar const pubkey[ 32 ] = { 7 };
  fd_yucacl_fee_write( test_fee, pubkey, 8UL, test_now-1L );
  srv_send( b0, 0, 0U );
  RUN_FOR( 64UL );
  ulong * fee_seq = &test_fee->seq; /* not FD_VOLATILE( test_fee->seq ): gcc 16 -Wstrict-aliasing flags it */
  FD_VOLATILE( *fee_seq ) = *fee_seq|1UL;
  srv_send( b0, 0, 0U );
  RUN_FOR( 64UL );
  fd_yucacl_client_housekeeping( ctx );
  FD_TEST( ctx->active_idx==0UL && blk_status==FD_YUCACL_STATUS_OVERRIDE_ACTIVE && !ctx->metrics.release );
  fd_yucacl_metrics_write( ctx );
  FD_TEST( FD_MGAUGE_GET( YUCACL, HEALTHY )==1UL && FD_MGAUGE_GET( YUCACL, BLOCK_BUILDER_REPORTED )==1UL );
  FD_TEST( FD_MGAUGE_GET( YUCACL, BUNDLE_TILE )==1UL );

  /* Without the bundle tile: active at once with no report, the block
     the builder's, the next slot its own */
  close_all();
  client_new( 1UL );
  ctx->fee = NULL;
  fanout_new();
  block_new();
  connect_session( b0 );
  prove( b0 );
  go_live( b0 );
  RUN_UNTIL( ctx->active_idx==0UL );
  FD_TEST( state( b0 )==FD_YUCACL_STATE_HEALTHY && !ctx->block_builder && !ctx->block_builder_warned );
  FD_TEST( tile_credit( 0 ) && !blk_status );
  FD_TEST( !tile_credit( 1 ) && blk_status==FD_YUCACL_STATUS_OVERRIDE_ACTIVE && ctx->metrics.takeover==1UL );
  fd_yucacl_leader_state_t ls700 = { .slot = 700UL, .slot_end_ns = test_now + 400000000L };
  pack_state( &ls700 );
  RUN_UNTIL( srv_leader_states( b0, &got )==1UL );
  FD_TEST( got.slot==700UL );
  fd_yucacl_client_housekeeping( ctx );
  FD_TEST( ctx->active_idx==0UL && !ctx->block_builder && !ctx->block_builder_warned );
  fd_yucacl_metrics_write( ctx );
  FD_TEST( FD_MGAUGE_GET( YUCACL, HEALTHY )==1UL && FD_MGAUGE_GET( YUCACL, BLOCK_OWNED )==1UL );
  FD_TEST( !FD_MGAUGE_GET( YUCACL, BUNDLE_TILE ) && !FD_MGAUGE_GET( YUCACL, BLOCK_BUILDER_REPORTED ) );
  close_all();
}

/* The leader's own transactions (fd_yucacl_txn.c) *************************/

/* txnm_make makes the dedup_resolv frag of a transaction: payload, as
   verify parsed it, from source at rx_ns.  Returns its size.  A
   payload over FD_TXN_MTU_V0 stands for a v1 transaction: it is parsed
   as its first FD_TXN_MTU_V0 bytes, enough for the tile, which reads its
   size and its instructions. */

static uchar txnm_buf[ FD_TPU_PARSED_MTU+64UL ] __attribute__((aligned(alignof(fd_txn_m_t)))); /* and one over FD_TPU_MTU */

static ulong
txnm_make( uchar const * payload,
           ulong         payload_sz,
           ulong         source,
           long          rx_ns ) {
  fd_txn_m_t * txnm = (fd_txn_m_t *)txnm_buf;
  memset( txnm_buf, 0, sizeof(txnm_buf) );
  txnm->payload_sz       = (ushort)payload_sz;
  txnm->source_tpu       = (uchar)source;
  txnm->first_seen_nanos = rx_ns;
  fd_memcpy( fd_txn_m_payload( txnm ), payload, payload_sz );
  txnm->txn_t_sz = (ushort)fd_txn_parse( payload, fd_ulong_min( payload_sz, FD_TXN_MTU_V0 ), fd_txn_m_txn_t( txnm ), NULL );
  FD_TEST( txnm->txn_t_sz );
  return fd_txn_m_realized_footprint( txnm, 1, 0 );
}

/* tx_make_sz is tx_make with instruction data that makes the
   transaction sz bytes (at least 300) */

static ulong
tx_make_sz( uchar * buf,
            ulong   id,
            ulong   sz ) {
  ulong base    = tx_make( buf, id );  /* its last byte the data length, 0 */
  ulong data_sz = sz-base-1UL;         /* two bytes of length */
  FD_TEST( sz>=300UL && data_sz>=128UL && data_sz<16384UL );
  buf[ base-1UL ] = (uchar)( 0x80UL | ( data_sz & 0x7fUL ) );
  buf[ base     ] = (uchar)( data_sz>>7 );
  for( ulong i=0UL; i<data_sz; i++ ) buf[ base+1UL+i ] = (uchar)( id+i );
  return sz;
}

/* local_txn hands the tile a transaction dedup passed, as its frag
   callbacks do: wanted, then pushed.  Returns 1 if the tile read it. */

static int
local_txn( ulong id,
           ulong sz,
           ulong source,
           long  rx_ns ) {
  uchar payload[ FD_TPU_MTU+1UL ];
  ulong payload_sz = sz ? tx_make_sz( payload, id, fd_ulong_min( sz, FD_TXN_MTU_V0 ) ) : tx_make( payload, id );
  if( sz>FD_TXN_MTU_V0 ) { memset( payload+payload_sz, 0, sz-payload_sz ); payload_sz = sz; }
  ulong frag_sz    = txnm_make( payload, payload_sz, source, rx_ns );
  if( !fd_yucacl_txn_wanted( ctx ) ) return 0;
  fd_yucacl_txn_push( ctx, (fd_txn_m_t const *)txnm_buf, frag_sz );
  return 1;
}

#define LOCAL( r ) ctx->metrics.local_txn[ FD_METRICS_ENUM_YUCACL_LOCAL_TXN_V_##r##_IDX ]

/* next_txns decodes the next ForwardBundlesMessage b received into
   fbm, a ForwardedTransactions of at most FD_YUCACL_TXN_MSG_MAX bytes,
   and returns how many it holds, 0 if none came */

static ulong
next_txns( srv_t * b ) {
  ulong read = b->msg_read;
  if( !srv_next_bundles( b, &fbm ) ) return 0UL;
  FD_TEST( fbm.which_msg==yuca_api_ForwardBundlesMessage_forwarded_transactions_tag );
  for( ulong i=read; i<b->msg_read; i++ ) FD_TEST( b->msgs[ i ].method!=METHOD_BUNDLES || b->msgs[ i ].sz<=FD_YUCACL_TXN_MSG_MAX );
  FD_TEST( fbm.msg.forwarded_transactions.txns_count>=1 && fbm.msg.forwarded_transactions.txns_count<=FD_YUCACL_TXN_PER_MSG );
  return fbm.msg.forwarded_transactions.txns_count;
}

/* check_txn checks a ForwardedTransaction is the transaction id of
   local_txn */

static void
check_txn( yuca_types_ForwardedTransaction const * t,
           ulong                                   id,
           ulong                                   sz,
           yuca_types_TxnSource                    source,
           uint                                    age_us ) {
  uchar payload[ FD_TPU_MTU ];
  ulong payload_sz = sz ? tx_make_sz( payload, id, fd_ulong_min( sz, FD_TXN_MTU_V0 ) ) : tx_make( payload, id );
  if( sz>FD_TXN_MTU_V0 ) { memset( payload+payload_sz, 0, sz-payload_sz ); payload_sz = sz; }
  FD_TEST( t->data.size==payload_sz && fd_memeq( t->data.bytes, payload, payload_sz ) );
  FD_TEST( t->source==source && t->age_us==age_us );
}

static void
test_local_txns( void ) {
  srv_t * b0 = &srvs[ 0 ];
  close_all();
  client_new( 1UL );
  b0->standby = 0;
  b0->caps    = 0UL;
  fd_yucacl_session_t * sess = session_of( b0 );

  /* No session, no leader window: nothing read, nothing to count */
  FD_TEST( !local_txn( 1UL, 0UL, FD_TXN_M_TPU_SOURCE_QUIC, test_now ) );
  for( ulong i=0UL; i<FD_METRICS_ENUM_YUCACL_LOCAL_TXN_CNT; i++ ) FD_TEST( !ctx->metrics.local_txn[ i ] );

  /* A builder that does not announce the capability gets none: a
     ForwardedTransactions would end its stream.  Counted, nothing
     queued, the streams carry their proof only. */
  connect_session( b0 );
  prove( b0 );
  go_live( b0 );
  RUN_UNTIL( ctx->active_idx==0UL );
  RUN_UNTIL( sess->bundle_stream[ 0 ] && sess->bundle_stream[ 1 ] );
  RUN_UNTIL( srv_pending( b0, METHOD_BUNDLES )==2UL );
  for( ulong i=0UL; i<2UL; i++ ) {
    FD_TEST( srv_next_bundles( b0, &fbm ) && fbm.which_msg==yuca_api_ForwardBundlesMessage_auth_proof_tag );
    check_proof( b0, &fbm.msg.auth_proof );
  }
  FD_TEST( !sess->caps );

  /* The builder owns the block, but outside its leader window no block
     of this leader can take a transaction: nothing read, nothing
     counted.  A leader slot it owns opens the window. */
  FD_TEST( !local_txn( 1UL, 0UL, FD_TXN_M_TPU_SOURCE_QUIC, test_now ) );
  for( ulong i=0UL; i<FD_METRICS_ENUM_YUCACL_LOCAL_TXN_CNT; i++ ) FD_TEST( !ctx->metrics.local_txn[ i ] );
  fd_yucacl_leader_state_t ls = { .slot = 400UL, .slot_end_ns = test_now+(long)1e12 };
  pack_state( &ls );
  FD_TEST( fd_yucacl_txn_deadline( ctx )==ls.slot_end_ns+FD_YUCACL_TXN_WINDOW_GAP_NS );
  FD_TEST( !local_txn( 1UL, 0UL, FD_TXN_M_TPU_SOURCE_QUIC, test_now ) );
  FD_TEST( !local_txn( 2UL, 0UL, FD_TXN_M_TPU_SOURCE_UDP,  test_now ) );
  FD_TEST( LOCAL( NO_CAPABILITY )==2UL && !ctx->txn_cnt && !ctx->txn_step_due );
  RUN_FOR( 64UL );
  FD_TEST( !srv_pending( b0, METHOD_BUNDLES ) );

  /* Only the slot report's bit: still none */
  b0->caps = FD_YUCACL_CAP_SLOT_REPORT;
  srv_send( b0, 0, 0U );
  RUN_UNTIL( sess->caps==FD_YUCACL_CAP_SLOT_REPORT );
  FD_TEST( !local_txn( 3UL, 0UL, FD_TXN_M_TPU_SOURCE_QUIC, test_now ) && LOCAL( NO_CAPABILITY )==3UL );

  /* Its heartbeat announces it: each transaction goes once, in order,
     with its source and its age; a simple vote and one over 4096 bytes
     never */
  b0->caps = FD_YUCACL_CAP_FORWARD_TXNS;
  srv_send( b0, 0, 0U );
  RUN_UNTIL( sess->caps==FD_YUCACL_CAP_FORWARD_TXNS );
  FD_TEST( !fd_yucacl_txn_step_due( ctx ) );
  FD_TEST( local_txn( 10UL, 0UL,    FD_TXN_M_TPU_SOURCE_QUIC,   test_now-5000000L ) );
  FD_TEST( fd_yucacl_txn_step_due( ctx ) ); /* no link to drain (a test): at once */
  FD_TEST( local_txn( 11UL, 0UL,    FD_TXN_M_TPU_SOURCE_BUNDLE, test_now-1L       ) ); /* under a microsecond: 0, not written */
  FD_TEST( local_txn( 12UL, 1232UL, FD_TXN_M_TPU_SOURCE_TXSEND, 0L                ) ); /* its arrival unknown */
  FD_TEST( local_txn( 13UL, 4097UL, FD_TXN_M_TPU_SOURCE_UDP,    test_now          ) );
  FD_TEST( local_txn( 14UL, 0UL,    200UL,                      test_now+1000L    ) ); /* a source the wire has no name for, a clock behind */
  FD_TEST( local_txn( 15UL, 4096UL, FD_TXN_M_TPU_SOURCE_UDP,    test_now          ) ); /* a v1 transaction's largest */
  ulong vote_sz = txnm_make( sample_vote, sample_vote_sz, FD_TXN_M_TPU_SOURCE_GOSSIP, test_now );
  FD_TEST( fd_yucacl_txn_wanted( ctx ) );
  fd_yucacl_txn_push( ctx, (fd_txn_m_t const *)txnm_buf, vote_sz );
  FD_TEST( ctx->txn_cnt==5UL && LOCAL( OVERSIZE )==1UL && LOCAL( VOTE )==1UL && !LOCAL( FORWARDED ) );
  RUN_UNTIL( srv_pending( b0, METHOD_BUNDLES ) );
  FD_TEST( next_txns( b0 )==5UL );
  yuca_types_ForwardedTransaction const * ft = fbm.msg.forwarded_transactions.txns;
  check_txn( &ft[ 0 ], 10UL, 0UL,    yuca_types_TxnSource_SOURCE_QUIC,         5000U );
  check_txn( &ft[ 1 ], 11UL, 0UL,    yuca_types_TxnSource_SOURCE_BLOCK_ENGINE, 0U    );
  check_txn( &ft[ 2 ], 12UL, 1232UL, yuca_types_TxnSource_SOURCE_SEND,         0U    );
  check_txn( &ft[ 3 ], 14UL, 0UL,    yuca_types_TxnSource_SOURCE_OTHER,        0U    );
  check_txn( &ft[ 4 ], 15UL, 4096UL, yuca_types_TxnSource_SOURCE_UDP,          0U    );
  RUN_FOR( 64UL );
  FD_TEST( LOCAL( FORWARDED )==5UL && !ctx->txn_cnt && !srv_pending( b0, METHOD_BUNDLES ) );
  FD_TEST( LOCAL( NO_CAPABILITY )==3UL && !LOCAL( QUEUE_FULL ) && !LOCAL( NO_SESSION ) );

  /* More than a message takes: FD_YUCACL_TXN_PER_MSG of them, then the
     rest, none held back to fill one; of the largest, as many as
     FD_YUCACL_TXN_MSG_MAX bytes take */
  for( ulong id=100UL; id<140UL; id++ ) FD_TEST( local_txn( id, 0UL, FD_TXN_M_TPU_SOURCE_QUIC, test_now ) );
  RUN_UNTIL( srv_pending( b0, METHOD_BUNDLES )==2UL );
  FD_TEST( next_txns( b0 )==32UL );
  for( ulong i=0UL; i<32UL; i++ ) check_txn( &ft[ i ], 100UL+i, 0UL, yuca_types_TxnSource_SOURCE_QUIC, 0U );
  FD_TEST( next_txns( b0 )==8UL );
  for( ulong i=0UL; i<8UL; i++ ) check_txn( &ft[ i ], 132UL+i, 0UL, yuca_types_TxnSource_SOURCE_QUIC, 0U );
  for( ulong id=200UL; id<220UL; id++ ) FD_TEST( local_txn( id, 1232UL, FD_TXN_M_TPU_SOURCE_QUIC, test_now ) );
  RUN_UNTIL( LOCAL( FORWARDED )==65UL );
  RUN_UNTIL( srv_pending( b0, METHOD_BUNDLES )==2UL );
  ulong per_msg = ( FD_YUCACL_TXN_MSG_MAX-4UL )/( FD_TXN_MTU_V0+14UL );
  FD_TEST( per_msg==13UL && next_txns( b0 )==per_msg );
  for( ulong i=0UL; i<per_msg; i++ ) check_txn( &ft[ i ], 200UL+i, 1232UL, yuca_types_TxnSource_SOURCE_QUIC, 0U );
  FD_TEST( next_txns( b0 )==20UL-per_msg );
  for( ulong i=0UL; i<20UL-per_msg; i++ ) check_txn( &ft[ i ], 200UL+per_msg+i, 1232UL, yuca_types_TxnSource_SOURCE_QUIC, 0U );
  for( ulong id=300UL; id<305UL; id++ ) FD_TEST( local_txn( id, 4096UL, FD_TXN_M_TPU_SOURCE_QUIC, test_now ) );
  RUN_UNTIL( LOCAL( FORWARDED )==70UL );
  RUN_UNTIL( srv_pending( b0, METHOD_BUNDLES )==2UL );
  per_msg = ( FD_YUCACL_TXN_MSG_MAX-4UL )/FD_YUCACL_TXN_ENC_MAX;
  FD_TEST( per_msg==3UL && next_txns( b0 )==per_msg );
  for( ulong i=0UL; i<per_msg; i++ ) check_txn( &ft[ i ], 300UL+i, 4096UL, yuca_types_TxnSource_SOURCE_QUIC, 0U );
  FD_TEST( next_txns( b0 )==5UL-per_msg );
  for( ulong i=0UL; i<5UL-per_msg; i++ ) check_txn( &ft[ i ], 300UL+per_msg+i, 4096UL, yuca_types_TxnSource_SOURCE_QUIC, 0U );

  /* A burst of FD_YUCACL_TXN_QUEUE_DEPTH, read before any goes, of the
     legacy largest: all wait, none is lost, and all go, in order */
  b0->msg_cnt = b0->msg_read = 0UL;
  ulong forwarded = LOCAL( FORWARDED );
  for( ulong id=0UL; id<FD_YUCACL_TXN_QUEUE_DEPTH; id++ ) FD_TEST( local_txn( 100000UL+id, 1232UL, FD_TXN_M_TPU_SOURCE_QUIC, test_now ) );
  FD_TEST( ctx->txn_cnt==FD_YUCACL_TXN_QUEUE_DEPTH && !LOCAL( QUEUE_FULL ) );
  for( ulong next=0UL; next<FD_YUCACL_TXN_QUEUE_DEPTH; ) {
    pump();
    while( next_txns( b0 ) ) {
      for( ulong i=0UL; i<fbm.msg.forwarded_transactions.txns_count; i++ ) check_txn( &ft[ i ], 100000UL+next++, 1232UL, yuca_types_TxnSource_SOURCE_QUIC, 0U );
    }
    b0->msg_cnt = b0->msg_read = 0UL; /* all read */
  }
  FD_TEST( LOCAL( FORWARDED )==forwarded+FD_YUCACL_TXN_QUEUE_DEPTH && !ctx->txn_cnt && !LOCAL( QUEUE_FULL ) );

  /* Of the largest, the payloads bound the queue: the oldest go for the
     newest, the queue holds as many as its bytes do, in order */
  for( ulong id=0UL; id<8192UL; id++ ) FD_TEST( local_txn( 200000UL+id, 4096UL, FD_TXN_M_TPU_SOURCE_QUIC, test_now ) );
  ulong held_cnt = ctx->txn_cnt;
  FD_TEST( held_cnt>=4928UL && held_cnt*FD_TPU_MTU<=FD_YUCACL_TXN_QUEUE_BYTES && LOCAL( QUEUE_FULL )==8192UL-held_cnt );
  for( ulong i=0UL; i<held_cnt; i++ ) {
    fd_yucacl_txn_t const * t = &ctx->txn_queue[ (ctx->txn_head+i) & (FD_YUCACL_TXN_QUEUE_DEPTH-1UL) ];
    ulong id; fd_memcpy( &id, ctx->txn_data+t->off%FD_YUCACL_TXN_QUEUE_BYTES+1UL, 8UL ); /* its signature's first bytes */
    FD_TEST( t->sz==4096UL && t->off%FD_YUCACL_TXN_QUEUE_BYTES+t->sz<=FD_YUCACL_TXN_QUEUE_BYTES && id==200000UL+8192UL-held_cnt+i );
  }
  for( ulong i=0UL; ctx->txn_cnt; i++ ) {
    FD_TEST( i<100000UL );
    pump();
    while( next_txns( b0 ) ) {}
    b0->msg_cnt = b0->msg_read = 0UL;
  }
  RUN_FOR( 64UL );
  while( next_txns( b0 ) ) {}
  ulong queue_full = LOCAL( QUEUE_FULL );

  /* The builder holds its ForwardBundles streams: the windows take what
     they take, the queue the rest, and once it is full each new one
     evicts the oldest, counted.  Nothing waits on it: every push
     returns. */
  RUN_FOR( 256UL ); /* the client has read the windows the builder opened */
  b0->hold_bundles = 1;
  forwarded = LOCAL( FORWARDED );
  for( ulong id=1000UL; id<1000UL+4UL*FD_YUCACL_TXN_QUEUE_DEPTH; id++ ) {
    FD_TEST( local_txn( id, 1232UL, FD_TXN_M_TPU_SOURCE_QUIC, test_now ) );
    if( !( id & 31UL ) ) RUN_FOR( 4UL );
  }
  RUN_FOR( 256UL );
  ulong in_flight = LOCAL( FORWARDED )-forwarded;
  FD_TEST( in_flight && in_flight<=2UL*65535UL/1232UL ); /* two stream windows of them, at most */
  FD_TEST( ctx->txn_cnt==FD_YUCACL_TXN_QUEUE_DEPTH );
  FD_TEST( LOCAL( QUEUE_FULL )-queue_full==4UL*FD_YUCACL_TXN_QUEUE_DEPTH-in_flight-FD_YUCACL_TXN_QUEUE_DEPTH );
  FD_TEST( ctx->metrics.txn_send_blocked[ FD_METRICS_ENUM_YUCACL_TXN_SEND_BLOCKED_V_STREAM_WINDOW_IDX ] ); /* both streams held */
  ulong held = 0UL;
  while( next_txns( b0 ) ) held += fbm.msg.forwarded_transactions.txns_count;
  FD_TEST( held==in_flight );

  /* The builder's next heartbeat takes the capability back: what waits
     is dropped, counted, and nothing more is read */
  ulong no_cap = LOCAL( NO_CAPABILITY );
  b0->caps = 0UL;
  srv_send( b0, 0, 0U );
  RUN_UNTIL( !sess->caps );
  RUN_UNTIL( !ctx->txn_cnt );
  FD_TEST( LOCAL( NO_CAPABILITY )==no_cap+FD_YUCACL_TXN_QUEUE_DEPTH );
  FD_TEST( !local_txn( 20UL, 0UL, FD_TXN_M_TPU_SOURCE_QUIC, test_now ) && LOCAL( NO_CAPABILITY )==no_cap+FD_YUCACL_TXN_QUEUE_DEPTH+1UL );

  /* What waits as the active session goes is dropped, counted: the
     next active builder gets what pack drops from its own block on */
  b0->caps = FD_YUCACL_CAP_FORWARD_TXNS;
  srv_send( b0, 0, 0U );
  RUN_UNTIL( sess->caps==FD_YUCACL_CAP_FORWARD_TXNS );
  for( ulong id=30UL; id<35UL; id++ ) FD_TEST( local_txn( id, 1232UL, FD_TXN_M_TPU_SOURCE_QUIC, test_now ) );
  FD_TEST( ctx->txn_cnt==5UL && !LOCAL( NO_SESSION ) );
  heartbeat( b0, 1, ULONG_MAX );
  FD_TEST( !ctx->txn_cnt && LOCAL( NO_SESSION )==5UL );
  FD_TEST( !local_txn( 36UL, 0UL, FD_TXN_M_TPU_SOURCE_QUIC, test_now ) && LOCAL( NO_SESSION )==5UL ); /* pack drops none now */

  /* A new connection starts with no capability, whatever the last one
     had: none until its own heartbeat announces it */
  heartbeat( b0, 0, 0UL );
  FD_TEST( sess->caps==FD_YUCACL_CAP_FORWARD_TXNS );
  srv_reset( b0 );
  RUN_UNTIL( sess->tcp_sock<0 );
  FD_TEST( !sess->caps );
  b0->caps = 0UL; /* the builder came back older */
  connect_session( b0 );
  prove( b0 );
  go_live( b0 );
  RUN_UNTIL( ctx->active_idx==0UL );
  ls.slot = 404UL; /* the change of session ended the window: the next leader slot opens one */
  pack_state( &ls );
  no_cap = LOCAL( NO_CAPABILITY );
  FD_TEST( !local_txn( 40UL, 0UL, FD_TXN_M_TPU_SOURCE_QUIC, test_now ) && LOCAL( NO_CAPABILITY )==no_cap+1UL );
  RUN_FOR( 64UL );
  while( srv_next_bundles( b0, &fbm ) ) FD_TEST( fbm.which_msg==yuca_api_ForwardBundlesMessage_auth_proof_tag );

  /* The counters as the tile writes them */
  fd_yucacl_metrics_write( ctx );
  FD_TEST( FD_MCNT_GET( YUCACL, LOCAL_TXN_FORWARDED )==LOCAL( FORWARDED ) && FD_MCNT_GET( YUCACL, LOCAL_TXN_QUEUE_FULL )==LOCAL( QUEUE_FULL ) );
  FD_TEST( FD_MCNT_GET( YUCACL, LOCAL_TXN_NO_CAPABILITY )==LOCAL( NO_CAPABILITY ) && FD_MCNT_GET( YUCACL, LOCAL_TXN_NO_SESSION )==5UL );
  FD_TEST( FD_MCNT_GET( YUCACL, LOCAL_TXN_OVERSIZE )==1UL && FD_MCNT_GET( YUCACL, LOCAL_TXN_VOTE )==1UL );
  FD_TEST( FD_MCNT_GET( YUCACL, TXN_SEND_BLOCKED_STREAM_WINDOW )==ctx->metrics.txn_send_blocked[ FD_METRICS_ENUM_YUCACL_TXN_SEND_BLOCKED_V_STREAM_WINDOW_IDX ] );
}

/* The leader window the transactions are read in: from the first
   leader state of a slot the active builder owns to the end of the last
   slot of its window (slot%4==3), or FD_YUCACL_TXN_WINDOW_GAP_NS past a
   slot with no next one; at its end what waits is dropped, counted */

static void
test_local_txn_window( void ) {
  srv_t * b0 = &srvs[ 0 ];
  close_all();
  client_new( 1UL );
  b0->standby = 0;
  b0->caps    = FD_YUCACL_CAP_FORWARD_TXNS;
  fd_yucacl_session_t * sess = session_of( b0 );
  connect_session( b0 );
  prove( b0 );
  go_live( b0 );
  RUN_UNTIL( ctx->active_idx==0UL && sess->caps==FD_YUCACL_CAP_FORWARD_TXNS );
  RUN_UNTIL( sess->bundle_stream[ 0 ] && sess->bundle_stream[ 1 ] );
  RUN_UNTIL( srv_pending( b0, METHOD_BUNDLES )==2UL );
  while( srv_next_bundles( b0, &fbm ) ) FD_TEST( fbm.which_msg==yuca_api_ForwardBundlesMessage_auth_proof_tag );
  for( ulong i=0UL; i<FD_METRICS_ENUM_YUCACL_LOCAL_TXN_CNT; i++ ) FD_TEST( !ctx->metrics.local_txn[ i ] );
  long const s = 400000000L;

  /* Before the window: nothing read */
  FD_TEST( !local_txn( 1UL, 0UL, FD_TXN_M_TPU_SOURCE_QUIC, test_now ) && fd_yucacl_txn_deadline( ctx )==LONG_MAX );

  /* Its slots: each one's first state moves the end; the gap covers the
     wait for the next one's, none past the last */
  fd_yucacl_leader_state_t ls = { .slot = 1000UL, .slot_end_ns = test_now+s };
  pack_state( &ls );
  FD_TEST( fd_yucacl_txn_deadline( ctx )==test_now+s+FD_YUCACL_TXN_WINDOW_GAP_NS );
  FD_TEST( local_txn( 2UL, 0UL, FD_TXN_M_TPU_SOURCE_QUIC, test_now ) && ctx->txn_cnt==1UL );
  ls.slot_end_ns += 1000L; pack_state( &ls ); /* a later state of the slot */
  FD_TEST( fd_yucacl_txn_deadline( ctx )==ls.slot_end_ns+FD_YUCACL_TXN_WINDOW_GAP_NS );
  for( ulong slot=1001UL; slot<=1003UL; slot++ ) {
    advance( s );
    ls = (fd_yucacl_leader_state_t){ .slot = slot, .slot_end_ns = test_now+s };
    pack_state( &ls );
    FD_TEST( local_txn( 2UL+slot-1000UL, 0UL, FD_TXN_M_TPU_SOURCE_QUIC, test_now ) );
  }
  FD_TEST( fd_yucacl_txn_deadline( ctx )==ls.slot_end_ns ); /* 1003 ends the window */
  RUN_UNTIL( LOCAL( FORWARDED )==4UL );

  /* The end: what waits is dropped, counted, and nothing more is read */
  for( ulong id=10UL; id<14UL; id++ ) FD_TEST( local_txn( id, 0UL, FD_TXN_M_TPU_SOURCE_QUIC, test_now ) );
  advance( s );
  pump();
  FD_TEST( !ctx->txn_cnt && LOCAL( WINDOW_ENDED )==4UL && LOCAL( FORWARDED )==4UL && fd_yucacl_txn_deadline( ctx )==LONG_MAX );
  FD_TEST( !local_txn( 20UL, 0UL, FD_TXN_M_TPU_SOURCE_QUIC, test_now ) && LOCAL( WINDOW_ENDED )==4UL );
  RUN_FOR( 64UL );
  ulong got = 0UL;
  while( next_txns( b0 ) ) got += fbm.msg.forwarded_transactions.txns_count;
  FD_TEST( got==4UL );

  /* A slot with no next one: the window ends the gap past it */
  ls = (fd_yucacl_leader_state_t){ .slot = 1004UL, .slot_end_ns = test_now+s };
  pack_state( &ls );
  advance( s+FD_YUCACL_TXN_WINDOW_GAP_NS-1L );
  pump();
  FD_TEST( fd_yucacl_txn_deadline( ctx )==test_now+1L );
  advance( 1L );
  pump();
  FD_TEST( fd_yucacl_txn_deadline( ctx )==LONG_MAX );

  /* A slot the builder does not own (pack opened it with the block its
     own) ends the window at once */
  ls = (fd_yucacl_leader_state_t){ .slot = 1008UL, .slot_end_ns = test_now+s };
  pack_state( &ls );
  FD_TEST( local_txn( 30UL, 0UL, FD_TXN_M_TPU_SOURCE_QUIC, test_now ) && local_txn( 31UL, 0UL, FD_TXN_M_TPU_SOURCE_QUIC, test_now ) );
  advance( s );
  ls = (fd_yucacl_leader_state_t){ .slot = 1009UL, .slot_end_ns = test_now+s };
  fd_yucacl_client_leader_state( ctx, &ls, 0L );
  FD_TEST( !ctx->txn_cnt && LOCAL( WINDOW_ENDED )==6UL && fd_yucacl_txn_deadline( ctx )==LONG_MAX );
  FD_TEST( !local_txn( 32UL, 0UL, FD_TXN_M_TPU_SOURCE_QUIC, test_now ) );
  FD_TEST( !LOCAL( QUEUE_FULL ) && !LOCAL( NO_SESSION ) && !LOCAL( NO_CAPABILITY ) );
  close_all();
}

/* The window opened early: replay's next leader message naming the
   next leader slot at most FD_YUCACL_FWD_LEAD_SLOTS ahead opens it
   while the active builder holds the block, for
   FD_YUCACL_TXN_EARLY_SLOT_NS per slot to it and one more, until the
   leader window's first state; not farther ahead, not without the
   block, not again in a window under way or one pack took back.  Back
   to back windows: the next one's message opens it again past the
   last slot of the one before, and what waits then goes. */

static void
test_local_txn_early( void ) {
  srv_t * b0 = &srvs[ 0 ];
  close_all();
  client_new( 1UL );
  b0->standby = 0;
  b0->caps    = FD_YUCACL_CAP_FORWARD_TXNS;
  fd_yucacl_session_t * sess = session_of( b0 );
  connect_session( b0 );
  prove( b0 );
  go_live( b0 );
  RUN_UNTIL( ctx->active_idx==0UL && sess->caps==FD_YUCACL_CAP_FORWARD_TXNS );
  RUN_UNTIL( sess->bundle_stream[ 0 ] && sess->bundle_stream[ 1 ] );
  RUN_UNTIL( srv_pending( b0, METHOD_BUNDLES )==2UL );
  while( srv_next_bundles( b0, &fbm ) ) FD_TEST( fbm.which_msg==yuca_api_ForwardBundlesMessage_auth_proof_tag );
  long const s    = 400000000L;
  long const slot = FD_YUCACL_TXN_EARLY_SLOT_NS;
  static ulong status;
  ctx->status = &status;
  FD_TEST( FD_YUCACL_FWD_LEAD_SLOTS==20UL );

  /* Without the block: nothing */
  status = 0UL;
  fd_yucacl_txn_next_leader( ctx, 980UL, 1000UL, test_now );
  FD_TEST( !ctx->txn_window_end );
  status = FD_YUCACL_STATUS_OVERRIDE_ACTIVE;

  /* 21 slots ahead, or none: nothing */
  fd_yucacl_txn_next_leader( ctx, 979UL, 1000UL, test_now );
  fd_yucacl_txn_next_leader( ctx, 998UL, ULONG_MAX, test_now );
  FD_TEST( !ctx->txn_window_end );
  FD_TEST( !local_txn( 1UL, 0UL, FD_TXN_M_TPU_SOURCE_QUIC, test_now ) );

  /* 20 slots ahead: a transaction then is forwarded */
  fd_yucacl_txn_next_leader( ctx, 980UL, 1000UL, test_now );
  FD_TEST( fd_yucacl_txn_deadline( ctx )==test_now+21L*slot );
  FD_TEST( local_txn( 2UL, 0UL, FD_TXN_M_TPU_SOURCE_QUIC, test_now ) );
  RUN_UNTIL( LOCAL( FORWARDED )==1UL );
  ulong got = 0UL;
  RUN_FOR( 64UL );
  while( next_txns( b0 ) ) got += fbm.msg.forwarded_transactions.txns_count;
  FD_TEST( got==1UL );

  /* A later message never moves the end back */
  long end = fd_yucacl_txn_deadline( ctx );
  advance( s );
  fd_yucacl_txn_next_leader( ctx, 999UL, 1000UL, test_now );
  FD_TEST( fd_yucacl_txn_deadline( ctx )==end );

  /* The first slot's state takes over; replay's messages in the window
     change nothing */
  fd_yucacl_leader_state_t ls = { .slot = 1000UL, .slot_end_ns = test_now+s };
  pack_state( &ls );
  FD_TEST( fd_yucacl_txn_deadline( ctx )==test_now+s+FD_YUCACL_TXN_WINDOW_GAP_NS );
  fd_yucacl_txn_next_leader( ctx, 999UL, 1001UL, test_now );
  FD_TEST( fd_yucacl_txn_deadline( ctx )==test_now+s+FD_YUCACL_TXN_WINDOW_GAP_NS );

  /* Back to back: the window's last slot ends it at its end, and the
     next window's message, which comes after that slot ends, opens it
     again; a transaction that waits then is not dropped */
  ls = (fd_yucacl_leader_state_t){ .slot = 1003UL, .slot_end_ns = test_now+s };
  pack_state( &ls );
  FD_TEST( fd_yucacl_txn_deadline( ctx )==test_now+s );
  advance( s );
  pump();
  FD_TEST( fd_yucacl_txn_deadline( ctx )==LONG_MAX );
  ulong window_ended = LOCAL( WINDOW_ENDED );
  fd_yucacl_txn_next_leader( ctx, 1003UL, 1004UL, test_now );
  FD_TEST( fd_yucacl_txn_deadline( ctx )==test_now+2L*slot );
  FD_TEST( local_txn( 5UL, 0UL, FD_TXN_M_TPU_SOURCE_BUNDLE, test_now ) );
  ls = (fd_yucacl_leader_state_t){ .slot = 1004UL, .slot_end_ns = test_now+s };
  pack_state( &ls );
  FD_TEST( fd_yucacl_txn_deadline( ctx )==test_now+s+FD_YUCACL_TXN_WINDOW_GAP_NS );
  RUN_UNTIL( LOCAL( FORWARDED )==2UL );
  FD_TEST( LOCAL( WINDOW_ENDED )==window_ended );
  RUN_FOR( 64UL );
  got = 0UL;
  while( next_txns( b0 ) ) got += fbm.msg.forwarded_transactions.txns_count;
  FD_TEST( got==1UL );

  /* No leader state comes: the window ends on its own */
  ctx->txn_window_end = 0L;
  fd_yucacl_txn_next_leader( ctx, 1010UL, 1012UL, test_now );
  FD_TEST( local_txn( 3UL, 0UL, FD_TXN_M_TPU_SOURCE_QUIC, test_now ) );
  advance( 3L*slot );
  pump();
  FD_TEST( !ctx->txn_cnt && fd_yucacl_txn_deadline( ctx )==LONG_MAX );

  /* A first state not owned closes it at once */
  fd_yucacl_txn_next_leader( ctx, 1014UL, 1016UL, test_now );
  FD_TEST( local_txn( 4UL, 0UL, FD_TXN_M_TPU_SOURCE_QUIC, test_now ) );
  ls = (fd_yucacl_leader_state_t){ .slot = 1016UL, .slot_end_ns = test_now+s };
  fd_yucacl_client_leader_state( ctx, &ls, 0L );
  FD_TEST( !ctx->txn_cnt && fd_yucacl_txn_deadline( ctx )==LONG_MAX );
  close_all();
}

/* Pack takes back a slot the builder owned (no batch for it in time):
   a later state of the slot not owned.  No more leader states go out
   for it or the rest of its window, the builder's batches for those
   slots are answered OUTSIDE_LEADER_SLOT, those for the next window
   go to verify, and the slot counts as Reclaimed at its end. */

static void
test_reclaim( void ) {
  srv_t * b0 = &srvs[ 0 ];
  close_all();
  client_new( 1UL );
  fanout_new();
  block_new();
  b0->standby = 0;
  connect_session( b0 );
  prove( b0 );
  go_live( b0 );
  RUN_UNTIL( ctx->active_idx==0UL );
  FD_TEST( tile_credit( 0 ) && !tile_credit( 1 ) && blk_status==FD_YUCACL_STATUS_OVERRIDE_ACTIVE );

  yuca_types_LeaderState got;
  long const s = 400000000L;
  fd_yucacl_leader_state_t ls = { .slot = 701UL, .slot_end_ns = test_now+s };
  pack_state( &ls );
  RUN_UNTIL( srv_leader_states( b0, &got )==1UL );
  FD_TEST( got.slot==701UL && ls_cnt( LS_SENT )==1UL );

  ls.owned = 0;
  fd_yucacl_client_leader_state( ctx, &ls, 0L );
  FD_TEST( !ctx->leader_owned && ctx->reclaim_until==703UL && ls_cnt( LS_RECLAIMED )==1UL && !ls_cnt( LS_NOT_OWNED ) );
  fd_yucacl_client_leader_state( ctx, &ls, 0L );
  FD_TEST( ls_cnt( LS_RECLAIMED )==1UL && ls_cnt( LS_NOT_OWNED )==1UL );

  tbatch_t * tbb = tb_add( 1U, 701UL, 1 ); tb_txn( tbb, 100UL );
  tbb = tb_add( 2U, 703UL, 1 ); tb_txn( tbb, 101UL );
  tbb = tb_add( 3U, 704UL, 1 ); tb_txn( tbb, 102UL );
  srv_batches( b0 );
  RUN_UNTIL( BATCH_RX( RECLAIMED )==2UL && ctx->pending_cnt==1UL );
  ulong n, outside = 0UL;
  RUN_UNTIL( (n = srv_results( b0 )) );
  for( ulong i=0UL; i<n; i++ ) {
    FD_TEST( !tres[ i ].committed && tres[ i ].nc.reason.scheduling_error==yuca_types_SchedulingError_OUTSIDE_LEADER_SLOT );
    outside |= 1UL<<tres[ i ].seq_id;
  }
  while( outside!=6UL ) {
    RUN_UNTIL( (n = srv_results( b0 )) );
    for( ulong i=0UL; i<n; i++ ) outside |= 1UL<<tres[ i ].seq_id;
  }
  FD_TEST( tile_credit( 1 )==0 );
  check_verify( verify_next(), 0UL, 3U, 704UL, ctx->ownership_gen, 0, 1, 1, 102UL );

  /* The window's next slot, opened stock: no leader state */
  advance( s );
  fd_yucacl_leader_state_t ls2 = { .slot = 702UL, .slot_end_ns = test_now+s, .ownership_gen = ctx->ownership_gen };
  fd_yucacl_client_leader_state( ctx, &ls2, 0L );
  RUN_FOR( 64UL );
  FD_TEST( !srv_leader_states( b0, &got ) && ls_cnt( LS_SENT )==1UL );

  /* 701 counted Reclaimed at its end, not as a slot the builder owned */
  ulong * healthy = ctx->metrics.healthy_slot;
  fd_yucacl_ingress_poll( ctx, test_now );
  FD_TEST( healthy[ FD_METRICS_ENUM_YUCACL_HEALTHY_SLOT_V_RECLAIMED_IDX ]==1UL );
  FD_TEST( !healthy[ FD_METRICS_ENUM_YUCACL_HEALTHY_SLOT_V_FRESH_WORK_IDX ] && !healthy[ FD_METRICS_ENUM_YUCACL_HEALTHY_SLOT_V_NO_FRESH_WORK_IDX ] );

  /* The next window is the builder's */
  advance( s );
  ls = (fd_yucacl_leader_state_t){ .slot = 704UL, .slot_end_ns = test_now+s };
  pack_state( &ls );
  RUN_UNTIL( srv_leader_states( b0, &got )==1UL );
  FD_TEST( got.slot==704UL && ctx->leader_owned );
  close_all();
}

/* The slot report (fd_yucacl_report.c) ************************************/

#define REPORT( r ) ctx->metrics.slot_report[ FD_METRICS_ENUM_YUCACL_SLOT_REPORT_V_##r##_IDX ]

/* next_report returns the next ClientSlotReport b received (the other
   scheduler messages skipped), NULL if none came */

static yuca_types_ClientSlotReport const *
next_report( srv_t * b ) {
  static yuca_api_SchedulerMessage msg;
  pb_size_t tag;
  while( (tag = srv_next_scheduler( b, &msg )) ) {
    if( tag==yuca_api_SchedulerMessageV0_client_slot_report_tag ) return &msg.versioned_msg.v0.msg.client_slot_report;
  }
  return NULL;
}

/* slot_make fills pack's counts of slot, each derived from k */

static fd_yucacl_slot_t test_slot;

static fd_yucacl_slot_t const *
slot_make( ulong slot,
           ulong k,
           ulong sig_cnt ) {
  memset( &test_slot, 0, sizeof(test_slot) );
  test_slot.slot  = slot;
  test_slot.owned = 1;
  for( ulong i=0UL; i<6UL; i++ ) {
    test_slot.local_held   [ i ] = k+i;
    test_slot.batch        [ i ] = 10UL*k+i;
    test_slot.wait_ns      [ i ] = 1000UL*( 100UL*k+i )+999UL;
  }
  for( ulong i=0UL; i<3UL; i++ ) test_slot.head_conflict[ i ] = 7UL*k+i;
  test_slot.first_schedule_delay_ns = (long)( 1000UL*( 40UL+k )+1UL );
  test_slot.sig_sampled             = sig_cnt;
  for( ulong i=0UL; i<fd_ulong_min( sig_cnt, FD_YUCACL_SLOT_SIG_MAX ); i++ ) memset( test_slot.sig[ i ], (int)( k+i ), 64UL );
  return &test_slot;
}

static void
test_slot_report( void ) {
  srv_t * b0 = &srvs[ 0 ];
  close_all();
  client_new( 1UL );
  b0->standby = 0;
  b0->caps    = FD_YUCACL_CAP_SLOT_REPORT;
  fd_yucacl_session_t * sess = session_of( b0 );
  connect_session( b0 );
  prove( b0 );
  go_live( b0 );
  RUN_UNTIL( ctx->active_idx==0UL );
  FD_TEST( sess->caps==FD_YUCACL_CAP_SLOT_REPORT );

  /* What the bundle and execle tiles count, as the tile reads their
     metrics */
  static ulong bundle_m[ FD_METRICS_TOTAL_SZ/sizeof(ulong) ];
  static ulong execle_m[ 2 ][ FD_METRICS_TOTAL_SZ/sizeof(ulong) ];
  ctx->bundle_metrics      = bundle_m;
  ctx->execle_metrics[ 0 ] = execle_m[ 0 ];
  ctx->execle_metrics[ 1 ] = execle_m[ 1 ];
  ctx->execle_cnt          = 2UL;
  ctx->tick_per_ns         = 2.0;
  ulong busy_idx = (ulong)fd_ulong_find_lsb( FD_METRICS_ENUM_TILE_REGIME_G_BUSY_MASK );

  /* What was counted before the slot opened is not the slot's */
  bundle_m[ MIDX( COUNTER, BUNDLE, BUNDLE_RX         ) ] = 9UL;
  bundle_m[ MIDX( COUNTER, BUNDLE, STANDALONE_TXN_RX ) ] = 21UL;
  execle_m[ 0 ][ MIDX( COUNTER, TILE, REGIME_DURATION_NANOS )+busy_idx ] = 2000UL*300UL; /* 300 us of ticks */
  execle_m[ 1 ][ MIDX( COUNTER, TILE, REGIME_DURATION_NANOS )+busy_idx ] = 2000UL*50UL;
  execle_m[ 1 ][ MIDX( COUNTER, TILE, REGIME_DURATION_NANOS )          ] = 77777UL;      /* a regime that is not busy */
  FD_TEST( !( FD_METRICS_ENUM_TILE_REGIME_G_BUSY_MASK & 1UL ) );
  ctx->metrics.bundle_sent[ 0 ] = 4UL; ctx->metrics.bundle_sent[ 1 ] = 3UL;
  ctx->metrics.bundle_dropped[ FD_METRICS_ENUM_YUCACL_BUNDLE_DROP_V_NO_SESSION_IDX ] = 1UL;
  ctx->metrics.bundle_dropped[ FD_METRICS_ENUM_YUCACL_BUNDLE_DROP_V_QUEUE_FULL_IDX ] = 2UL;
  ctx->metrics.bundle_dropped[ FD_METRICS_ENUM_YUCACL_BUNDLE_DROP_V_MALFORMED_IDX  ] = 3UL;
  LOCAL( FORWARDED ) = 50UL; LOCAL( NO_SESSION ) = 1UL; LOCAL( NO_CAPABILITY ) = 2UL; LOCAL( QUEUE_FULL ) = 4UL; LOCAL( OVERSIZE ) = 8UL;
  LOCAL( VOTE ) = 1000UL; /* never forwarded: not a drop of the forward path */

  /* A slot the builder owned to its end, its last batch 30 ms before
     the end, one more 2 ms after it: the report goes
     FD_YUCACL_REPORT_DELAY_NS after pack closed the slot, not before */
  long ms = 1000000L;
  fd_yucacl_leader_state_t ls = { .slot = 800UL, .slot_end_ns = test_now+400L*ms };
  pack_state( &ls );
  bundle_m[ MIDX( COUNTER, BUNDLE, BUNDLE_RX         ) ] += 9UL;
  bundle_m[ MIDX( COUNTER, BUNDLE, STANDALONE_TXN_RX ) ] += 21UL;
  execle_m[ 0 ][ MIDX( COUNTER, TILE, REGIME_DURATION_NANOS )+busy_idx ] += 2000UL*300UL;
  execle_m[ 1 ][ MIDX( COUNTER, TILE, REGIME_DURATION_NANOS )+busy_idx ] += 2000UL*50UL;
  execle_m[ 1 ][ MIDX( COUNTER, TILE, REGIME_DURATION_NANOS )          ] += 77777UL;
  ctx->metrics.bundle_sent[ 0 ] += 4UL; ctx->metrics.bundle_sent[ 1 ] += 3UL;
  for( ulong i=0UL; i<3UL; i++ ) ctx->metrics.bundle_dropped[ i ] += 1UL+i;
  LOCAL( FORWARDED ) += 50UL; LOCAL( NO_SESSION ) += 1UL; LOCAL( NO_CAPABILITY ) += 2UL; LOCAL( QUEUE_FULL ) += 4UL; LOCAL( OVERSIZE ) += 8UL;
  LOCAL( WINDOW_ENDED ) += 16UL;
  LOCAL( VOTE ) += 1000UL;
  fd_yucacl_ingress_batch( ctx, 800UL, test_now+370L*ms, 2UL );
  advance( 401L*ms );
  fd_yucacl_report_slot( ctx, slot_make( 800UL, 3UL, 2UL ), test_now );
  FD_TEST( ctx->report_cnt==1UL && fd_yucacl_report_deadline( ctx )==test_now+FD_YUCACL_REPORT_DELAY_NS );
  fd_yucacl_ingress_batch( ctx, 800UL, test_now+1L*ms, 1UL ); /* 2 ms after the end */
  advance( FD_YUCACL_REPORT_DELAY_NS-1L );
  keep_alive( b0 );
  FD_TEST( ctx->report_cnt==1UL && !next_report( b0 ) && !REPORT( SENT ) );
  advance( 1L );
  RUN_UNTIL( REPORT( SENT )==1UL );
  yuca_types_ClientSlotReport const * r;
  RUN_UNTIL( ( advance( FD_YUCACL_REPORT_RETRY_NS ), r = next_report( b0 ) ) ); /* a stream busy at the step is tried again */
  FD_TEST( r->slot==800UL && !ctx->report_cnt && fd_yucacl_report_deadline( ctx )==LONG_MAX );
  FD_TEST( r->local_held_count==6 && r->batches_count==6 && r->wait_us_count==6 && r->head_conflict_count==3 && r->bundles_dropped_count==3 );
  for( ulong i=0UL; i<6UL; i++ ) FD_TEST( r->local_held[ i ]==3UL+i && r->batches[ i ]==30UL+i && r->wait_us[ i ]==300UL+i );
  for( ulong i=0UL; i<3UL; i++ ) FD_TEST( r->head_conflict[ i ]==21UL+i && r->bundles_dropped[ i ]==1UL+i );
  FD_TEST( r->be_bundles_rx==9U && r->be_packets_rx==21U && r->bundles_forwarded==7U );
  FD_TEST( r->txns_forwarded==50U && r->txns_fwd_dropped==31U );
  FD_TEST( r->last_ingress_lead_us==-2000 && r->first_schedule_delay_us==43U && r->execle_busy_us==350UL );
  FD_TEST( r->dropped_sampled==2U && r->dropped_sigs_count==2 );
  for( ulong i=0UL; i<64UL; i++ ) FD_TEST( r->dropped_sigs[ 0 ][ i ]==3 && r->dropped_sigs[ 1 ][ i ]==4 );
  FD_TEST( !r->held_outside_sampled && !r->held_outside_sigs_count );

  /* The next slot's counts are its own, not cumulative, and what was
     counted between the slots is neither's; of the sampled signatures
     the first FD_YUCACL_SLOT_SIG_MAX are listed, all counted; a slot
     with no batch has no lead */
  bundle_m[ MIDX( COUNTER, BUNDLE, STANDALONE_TXN_RX ) ] += 5UL;
  ls = (fd_yucacl_leader_state_t){ .slot = 801UL, .slot_end_ns = test_now+400L*ms };
  pack_state( &ls );
  ls.slot_cu_budget_remaining = 1U; /* a later state of the slot does not start it again */
  bundle_m[ MIDX( COUNTER, BUNDLE, BUNDLE_RX ) ] += 3UL;
  pack_state( &ls );
  execle_m[ 0 ][ MIDX( COUNTER, TILE, REGIME_DURATION_NANOS )+busy_idx ] += 2000UL*7UL;
  ctx->metrics.bundle_sent[ 1 ] += 5UL;
  LOCAL( FORWARDED ) += 1UL; LOCAL( QUEUE_FULL ) += 2UL;
  advance( 400L*ms );
  slot_make( 801UL, 5UL, 40UL );
  test_slot.held_outside_sampled = 41UL; /* sampled before the window: of them too the first FD_YUCACL_SLOT_SIG_MAX listed */
  for( ulong i=0UL; i<FD_YUCACL_SLOT_SIG_MAX; i++ ) memset( test_slot.held_outside_sig[ i ], (int)( 0x80UL+i ), 64UL );
  fd_yucacl_report_slot( ctx, &test_slot, test_now );
  advance( FD_YUCACL_REPORT_DELAY_NS );
  RUN_UNTIL( ( advance( FD_YUCACL_REPORT_RETRY_NS ), r = next_report( b0 ) ) ); /* a stream busy at the step is tried again */
  FD_TEST( r->slot==801UL && r->local_held[ 5 ]==10U && r->batches[ 0 ]==50U );
  FD_TEST( r->be_bundles_rx==3U && !r->be_packets_rx && r->bundles_forwarded==5U && !r->bundles_dropped[ 0 ] && !r->bundles_dropped[ 2 ] );
  FD_TEST( r->txns_forwarded==1U && r->txns_fwd_dropped==2U && r->execle_busy_us==7UL && !r->last_ingress_lead_us );
  FD_TEST( r->dropped_sampled==40U && r->dropped_sigs_count==32 && r->dropped_sigs[ 31 ][ 63 ]==36 );
  FD_TEST( r->held_outside_sampled==41U && r->held_outside_sigs_count==32 );
  for( ulong i=0UL; i<64UL; i++ ) FD_TEST( r->held_outside_sigs[ 0 ][ i ]==0x80 && r->held_outside_sigs[ 31 ][ i ]==0x9f );
  FD_TEST( REPORT( SENT )==2UL );

  /* A slot no builder owned to its end gets none: pack opened it with
     the block its own, the tile never saw its leader state, or the
     active session changed in it.  Its counts are not the next slot's. */
  ctx->metrics.bundle_sent[ 0 ] = 100UL;
  ls = (fd_yucacl_leader_state_t){ .slot = 802UL, .slot_end_ns = test_now+400L*ms };
  pack_state( &ls );
  slot_make( 802UL, 1UL, 0UL ); test_slot.owned = 0;
  fd_yucacl_report_slot( ctx, &test_slot, test_now );
  fd_yucacl_report_slot( ctx, slot_make( 900UL, 1UL, 0UL ), test_now );
  FD_TEST( REPORT( NOT_OWNED )==2UL && !ctx->report_cnt );
  ls = (fd_yucacl_leader_state_t){ .slot = 803UL, .slot_end_ns = test_now+400L*ms };
  pack_state( &ls );
  fd_yucacl_ingress_disown( ctx, 803UL, test_now+1L );
  fd_yucacl_report_slot( ctx, slot_make( 803UL, 1UL, 0UL ), test_now );
  FD_TEST( REPORT( NOT_OWNED )==3UL && !ctx->report_cnt );
  ls = (fd_yucacl_leader_state_t){ .slot = 804UL, .slot_end_ns = test_now+400L*ms };
  pack_state( &ls );
  fd_yucacl_report_slot( ctx, slot_make( 804UL, 1UL, 0UL ), test_now );
  advance( FD_YUCACL_REPORT_DELAY_NS );
  RUN_UNTIL( ( advance( FD_YUCACL_REPORT_RETRY_NS ), r = next_report( b0 ) ) ); /* a stream busy at the step is tried again */
  FD_TEST( r->slot==804UL && !r->bundles_forwarded && REPORT( SENT )==3UL );

  /* A builder that does not take reports, as its last heartbeat says
     when the report is due, gets none (it would end the stream) */
  ls = (fd_yucacl_leader_state_t){ .slot = 805UL, .slot_end_ns = test_now+400L*ms };
  pack_state( &ls );
  fd_yucacl_report_slot( ctx, slot_make( 805UL, 1UL, 0UL ), test_now );
  b0->caps = FD_YUCACL_CAP_FORWARD_TXNS;
  srv_send( b0, 0, 0U );
  RUN_UNTIL( sess->caps==FD_YUCACL_CAP_FORWARD_TXNS );
  advance( FD_YUCACL_REPORT_DELAY_NS );
  RUN_UNTIL( REPORT( NO_CAPABILITY )==1UL );
  FD_TEST( !ctx->report_cnt && !next_report( b0 ) );

  /* More slots than FD_YUCACL_REPORT_MAX wait: the oldest goes
     unsent.  The session that owned them closes before they are due:
     none is sent to the connection that follows. */
  b0->caps = FD_YUCACL_CAP_SLOT_REPORT;
  srv_send( b0, 0, 0U );
  RUN_UNTIL( sess->caps==FD_YUCACL_CAP_SLOT_REPORT );
  for( ulong slot=810UL; slot<810UL+FD_YUCACL_REPORT_MAX+1UL; slot++ ) {
    ls = (fd_yucacl_leader_state_t){ .slot = slot, .slot_end_ns = test_now+400L*ms };
    pack_state( &ls );
    fd_yucacl_report_slot( ctx, slot_make( slot, 1UL, 0UL ), test_now );
  }
  FD_TEST( ctx->report_cnt==FD_YUCACL_REPORT_MAX && REPORT( QUEUE_FULL )==1UL );
  FD_TEST( ctx->report[ ctx->report_head ].msg.slot==811UL );
  srv_reset( b0 );
  RUN_UNTIL( sess->tcp_sock<0 );
  connect_session( b0 );
  prove( b0 );
  go_live( b0 );
  RUN_UNTIL( ctx->active_idx==0UL );
  advance( FD_YUCACL_REPORT_DELAY_NS );
  RUN_UNTIL( !ctx->report_cnt );
  FD_TEST( REPORT( NO_SESSION )==FD_YUCACL_REPORT_MAX && REPORT( SENT )==3UL && !next_report( b0 ) );

  /* A report due never waits for a session to step: with the client
     disabled it is dropped, counted, and is no deadline any more (the
     tile would step at every turn of its loop) */
  ls = (fd_yucacl_leader_state_t){ .slot = 830UL, .slot_end_ns = test_now+400L*ms };
  pack_state( &ls );
  fd_yucacl_report_slot( ctx, slot_make( 830UL, 1UL, 0UL ), test_now );
  advance( FD_YUCACL_REPORT_DELAY_NS );
  FD_TEST( ctx->report_cnt==1UL && fd_yucacl_report_deadline( ctx )<=test_now );
  ctx->enabled = 0;
  FD_TEST( !fd_yucacl_client_step( ctx, ~0UL ) );
  FD_TEST( !ctx->report_cnt && fd_yucacl_report_deadline( ctx )==LONG_MAX && REPORT( NO_SESSION )==FD_YUCACL_REPORT_MAX+1UL );
  ctx->enabled = 1;

  fd_yucacl_metrics_write( ctx );
  FD_TEST( FD_MCNT_GET( YUCACL, SLOT_REPORT_SENT )==3UL && FD_MCNT_GET( YUCACL, SLOT_REPORT_NOT_OWNED )==3UL );
  FD_TEST( FD_MCNT_GET( YUCACL, SLOT_REPORT_NO_CAPABILITY )==1UL && FD_MCNT_GET( YUCACL, SLOT_REPORT_QUEUE_FULL )==1UL );
  FD_TEST( FD_MCNT_GET( YUCACL, SLOT_REPORT_NO_SESSION )==FD_YUCACL_REPORT_MAX+1UL );
}

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );
  fd_metrics_register( (ulong *)fd_metrics_new( metrics_scratch, 0UL ) );

  FD_TEST( fd_sha512_join( fd_sha512_new( test_sha ) ) );
  uchar public_a[ 32 ];
  uchar public_b[ 32 ];
  test_key( 0x60, public_b );
  test_key( 0x40, public_a );

  void * ks_mem = aligned_alloc( fd_keyswitch_align(), fd_keyswitch_footprint() );
  FD_TEST( ks_mem );
  ks = fd_keyswitch_join( fd_keyswitch_new( ks_mem, FD_KEYSWITCH_STATE_UNLOCKED ) );
  FD_TEST( ks );
  for( ulong i=0UL; i<FD_YUCACL_SESSION_MAX; i++ ) {
    grpc_mem[ i ] = aligned_alloc( fd_grpc_client_align(), fd_ulong_align_up( fd_grpc_client_footprint( FD_YUCACL_BUF_MAX ), fd_grpc_client_align() ) );
    FD_TEST( grpc_mem[ i ] );
  }
  test_now = (long)1.7e18;

  /* One builder: the session ********************************************/

  srv_t * b0 = &srvs[ 0 ];
  srv_t * b1 = &srvs[ 1 ];
  b1->fd = -1; /* the secondary is not there yet */
  srv_open( b0 );
  client_new( 1UL );

  /* Auth success ******************************************************/

  connect_session( b0 );

  /* A leader slot that opens with no active session is no builder's */
  long slot_end_100 = test_now + 400000000L;
  fd_yucacl_leader_state_t ls100 = { .slot = 100UL, .slot_end_ns = slot_end_100, .slot_cu_budget_remaining = 48000000U };
  pack_state( &ls100 );
  FD_TEST( ls_cnt( LS_NOT_OWNED )==1UL && !ls_cnt( LS_SENT ) && !ctx->leader_owned && !ctx->leader_pending );

  prove( b0 );
  FD_TEST( state( b0 )==FD_YUCACL_STATE_AUTHENTICATING );
  FD_TEST( !ctx->metrics.auth[ FD_METRICS_ENUM_YUCACL_OUTCOME_V_OK_IDX ] );

  /* The first BuilderHeartBeat is the proof accepted: the session goes
     live, heartbeats at once and polls the config at once */
  srv_headers( b0, b0->call[ METHOD_STREAM ] );
  srv_send( b0, 0, 0U );
  RUN_UNTIL( b0->call_cnt[ METHOD_CONFIG ]==1UL );
  FD_TEST( state( b0 )==FD_YUCACL_STATE_LIVE );
  FD_TEST( ctx->metrics.auth[ FD_METRICS_ENUM_YUCACL_OUTCOME_V_OK_IDX   ]==1UL );
  FD_TEST( ctx->metrics.auth[ FD_METRICS_ENUM_YUCACL_OUTCOME_V_FAIL_IDX ]==0UL );
  yuca_api_SchedulerMessage msg;
  FD_TEST( srv_next_scheduler( b0, &msg )==yuca_api_SchedulerMessageV0_heart_beat_tag );
  FD_TEST( msg.versioned_msg.v0.msg.heart_beat.time_sent_microseconds==(ulong)test_now/1000UL );
  FD_TEST( HB_OK==1UL );

  /* Config poll: the answer is kept */
  FD_TEST( !ctx->session[ 0 ].config_ts );
  srv_config( b0, 9001U );
  RUN_UNTIL( ctx->metrics.config[ FD_METRICS_ENUM_YUCACL_OUTCOME_V_OK_IDX ]==1UL );
  FD_TEST( ctx->session[ 0 ].config_ts==test_now );
  FD_TEST( ctx->session[ 0 ].config.has_tpu_sock && !strcmp( ctx->session[ 0 ].config.tpu_sock.ip, "10.0.0.7" ) && ctx->session[ 0 ].config.tpu_sock.port==9001U );
  FD_TEST( ctx->session[ 0 ].config.shred_socks_count==1U && ctx->session[ 0 ].config.shred_socks[ 0 ].port==8001U );

  /* Live, the session was not active before its config; active in the
     middle of slot 100, it builds from the next leader slot: 100 stays
     no builder's, its later states included (a takeover mid-slot) */
  yuca_types_LeaderState got;
  RUN_UNTIL( ctx->active_idx==0UL );
  RUN_FOR( 64UL );
  ls100.slot_cu_budget_remaining = 47000000U;
  pack_state( &ls100 );
  RUN_FOR( 64UL );
  FD_TEST( !srv_leader_states( b0, &got ) && !ls_cnt( LS_SENT ) && ls_cnt( LS_NOT_OWNED )==2UL );
  FD_TEST( !ctx->leader_owned && !ctx->leader_pending && ctx->leader_state.slot==100UL );

  /* Heartbeat timing: nothing before 5 s, one at 5 s (the builder's
     own heartbeats every 2 s keep the session) */
  long live_ts = test_now;
  advance( 2000000000L ); srv_send( b0, 0, 0U ); RUN_FOR( 64UL );
  advance( 2000000000L ); srv_send( b0, 0, 0U ); RUN_FOR( 64UL );
  advance(  999999999L );                    RUN_FOR( 64UL );
  FD_TEST( test_now==live_ts+FD_YUCACL_HEARTBEAT_NS-1L );
  FD_TEST( HB_OK==1UL && !srv_next_scheduler( b0, &msg ) );
  FD_TEST( b0->call_cnt[ METHOD_CONFIG ]==1UL );
  advance( 1L );
  RUN_UNTIL( HB_OK==2UL );
  RUN_UNTIL( b0->call_cnt[ METHOD_CONFIG ]==2UL );
  FD_TEST( srv_next_scheduler( b0, &msg )==yuca_api_SchedulerMessageV0_heart_beat_tag );
  RUN_FOR( 64UL );
  FD_TEST( HB_OK==2UL && !srv_next_scheduler( b0, &msg ) );

  /* Config poll: every 5 s, a failed call counted (and kept the last) */
  srv_trailers( b0, b0->call[ METHOD_CONFIG ], FD_GRPC_STATUS_UNAVAILABLE, "busy", 1 );
  RUN_UNTIL( ctx->metrics.config[ FD_METRICS_ENUM_YUCACL_OUTCOME_V_FAIL_IDX ]==1UL );
  FD_TEST( ctx->session[ 0 ].config.tpu_sock.port==9001U && state( b0 )==FD_YUCACL_STATE_HEALTHY );

  /* Ping -> Pong, with the Ping's id */
  srv_send( b0, 1, 0xdeadbeefU );
  yuca_api_SchedulerMessage pong;
  pb_size_t tag;
  RUN_UNTIL( (tag = srv_next_scheduler( b0, &pong )) );
  FD_TEST( tag==yuca_api_SchedulerMessageV0_pong_tag );
  FD_TEST( pong.versioned_msg.v0.msg.pong.id==0xdeadbeefU );
  FD_TEST( ctx->metrics.pong_tx[ FD_METRICS_ENUM_YUCACL_OUTCOME_V_OK_IDX ]==1UL );

  /* LeaderState ******************************************************/

  /* A new slot goes at once, without a step: slot, tick 0, CU left, the
     time left, the parent */
  long slot_end_101 = test_now + 400000000L;
  fd_yucacl_leader_state_t ls101 = { .slot = 101UL, .slot_end_ns = slot_end_101, .slot_cu_budget_remaining = 1000U,
                                     .has_parent = 1, .parent_slot = 99UL };
  for( ulong i=0UL; i<32UL; i++ ) ls101.parent_block_id[ i ] = (uchar)( 0xa0UL+i );
  pack_state( &ls101 );
  FD_TEST( ls_cnt( LS_SENT )==1UL && !ctx->leader_pending && ctx->leader_owned );
  RUN_UNTIL( srv_leader_states( b0, &got )==1UL );
  FD_TEST( got.slot==101UL && got.tick==0U && got.slot_cu_budget_remaining==1000U );
  FD_TEST( got.has_slot_remaining_ns && got.slot_remaining_ns==400000000UL );
  FD_TEST( got.has_parent_slot && got.parent_slot==99UL );
  FD_TEST( got.has_parent_block_id && fd_memeq( got.parent_block_id, ls101.parent_block_id, 32UL ) );
  FD_TEST( !got.has_atomic_batches_enabled );

  /* The same slot waits for the step; two before it: the first is
     replaced, only the latest goes */
  ls101.slot_cu_budget_remaining = 900U;
  pack_state( &ls101 );
  FD_TEST( ls_cnt( LS_SENT )==1UL && ctx->leader_pending );
  ls101.slot_cu_budget_remaining = 800U;
  pack_state( &ls101 );
  FD_TEST( ls_cnt( LS_REPLACED )==1UL );
  RUN_UNTIL( ls_cnt( LS_SENT )==2UL );
  RUN_FOR( 64UL );
  FD_TEST( srv_leader_states( b0, &got )==1UL && got.slot_cu_budget_remaining==800U && got.tick==0U );
  FD_TEST( ls_cnt( LS_SENT )==2UL && !ctx->leader_pending );

  /* The client busy with the last one: a new slot right after it waits,
     counted, then the step sends it */
  fd_yucacl_leader_state_t ls102 = { .slot = 102UL, .slot_end_ns = test_now +  800000000L, .slot_cu_budget_remaining = 700U };
  fd_yucacl_leader_state_t ls103 = { .slot = 103UL, .slot_end_ns = test_now + 1200000000L, .slot_cu_budget_remaining = 600U };
  pack_state( &ls102 );
  pack_state( &ls103 );
  FD_TEST( ls_cnt( LS_SENT )==3UL && ls_cnt( LS_BLOCKED )==1UL && ctx->leader_pending );
  RUN_UNTIL( ls_cnt( LS_SENT )==4UL );
  RUN_FOR( 64UL );
  FD_TEST( srv_leader_states( b0, &got )==2UL && got.slot==103UL && got.slot_cu_budget_remaining==600U );
  FD_TEST( got.has_slot_remaining_ns && got.slot_remaining_ns==1200000000UL );

  /* Its slot just over: still sent within the 10 ms grace, the time left
     floored at 0 ... */
  advance( 1200000000L+FD_YUCACL_LEADER_STATE_GRACE_NS-1L );
  ls103.slot_cu_budget_remaining = 500U;
  pack_state( &ls103 );
  RUN_UNTIL( ls_cnt( LS_SENT )==5UL );
  FD_TEST( srv_leader_states( b0, &got )==1UL && got.slot==103UL && got.has_slot_remaining_ns && got.slot_remaining_ns==0UL );

  /* ... and dropped, forgotten, after it */
  advance( 1L );
  ls103.slot_cu_budget_remaining = 400U;
  pack_state( &ls103 );
  RUN_FOR( 64UL );
  FD_TEST( ls_cnt( LS_EXPIRED )==1UL && ls_cnt( LS_SENT )==5UL );
  FD_TEST( ctx->leader_state.slot==ULONG_MAX && !ctx->leader_pending && !srv_leader_states( b0, &got ) );

  /* No slot: dropped */
  fd_yucacl_leader_state_t no_slot = { .slot = ULONG_MAX, .slot_end_ns = test_now + 400000000L };
  pack_state( &no_slot );
  RUN_FOR( 64UL );
  FD_TEST( ls_cnt( LS_NOT_LEADER )==1UL && ls_cnt( LS_SENT )==5UL && !ctx->leader_pending && !srv_leader_states( b0, &got ) );

  /* No slot end: no time left; a parent with no block id: the parent
     slot alone */
  fd_yucacl_leader_state_t ls104 = { .slot = 104UL, .slot_cu_budget_remaining = 300U, .has_parent = 1, .parent_slot = 103UL };
  pack_state( &ls104 );
  RUN_UNTIL( srv_leader_states( b0, &got )==1UL );
  FD_TEST( got.slot==104UL && !got.has_slot_remaining_ns );
  FD_TEST( got.has_parent_slot && got.parent_slot==103UL && !got.has_parent_block_id );
  FD_TEST( ls_cnt( LS_SENT )==6UL && !ls_cnt( LS_NO_STREAM ) && ls_cnt( LS_NOT_OWNED )==2UL && ls_cnt( LS_REPLACED )==1UL );

  /* An Alpenglow window's last block can open with its 4 slots, 1.6 s,
     left: sent whole.  More than 2 s left, which the builder refuses
     (NoTiming): sent as 2 s, exactly 2 s as it is */
  FD_TEST( FD_YUCACL_SLOT_REMAINING_MAX_NS==2000000000L );
  fd_yucacl_leader_state_t ls105 = { .slot = 105UL, .slot_end_ns = test_now + 1600000000L };
  pack_state( &ls105 );
  RUN_UNTIL( srv_leader_states( b0, &got )==1UL );
  FD_TEST( got.slot==105UL && got.has_slot_remaining_ns && got.slot_remaining_ns==1600000000UL );
  fd_yucacl_leader_state_t ls106 = { .slot = 106UL, .slot_end_ns = test_now + FD_YUCACL_SLOT_REMAINING_MAX_NS };
  pack_state( &ls106 );
  RUN_UNTIL( srv_leader_states( b0, &got )==1UL );
  FD_TEST( got.slot==106UL && got.has_slot_remaining_ns && got.slot_remaining_ns==2000000000UL );
  fd_yucacl_leader_state_t ls107 = { .slot = 107UL, .slot_end_ns = test_now + FD_YUCACL_SLOT_REMAINING_MAX_NS + 1L };
  pack_state( &ls107 );
  RUN_UNTIL( srv_leader_states( b0, &got )==1UL );
  FD_TEST( got.slot==107UL && got.has_slot_remaining_ns && got.slot_remaining_ns==2000000000UL );
  FD_TEST( ls_cnt( LS_SENT )==9UL );

  /* Silence: the builder's last heartbeat was 4 s after live; 6 s after
     it, and not before, the client closes and backs off */
  long last_hb = live_ts+4000000000L;
  advance( last_hb+FD_YUCACL_SILENCE_NS-1L-test_now );
  srv_send( b0, 1, 7U ); /* a Ping keeps no session alive */
  RUN_FOR( 64UL );
  FD_TEST( state( b0 )==FD_YUCACL_STATE_HEALTHY );
  advance( 1L );
  RUN_UNTIL( b0->eof );
  FD_TEST( state( b0 )==FD_YUCACL_STATE_DISCONNECTED );
  FD_TEST( ctx->metrics.disconnect_reason[ FD_METRICS_ENUM_YUCACL_DISCONNECT_V_SILENCE_IDX ]==1UL );
  /* a live session resets the backoff: the first wait is [1/8,1/4) s */
  FD_TEST( ctx->session[ 0 ].backoff_until>=test_now+FD_YUCACL_BACKOFF_NS/2L && ctx->session[ 0 ].backoff_until<test_now+FD_YUCACL_BACKOFF_NS );
  advance( ctx->session[ 0 ].backoff_until-test_now-1L );
  RUN_FOR( 64UL );
  FD_TEST( !srv_accept( b0 ) && state( b0 )==FD_YUCACL_STATE_DISCONNECTED );

  /* Reconnect, and auth failure: the builder refuses the proof */
  connect_session( b0 );
  prove( b0 );
  srv_trailers( b0, b0->call[ METHOD_STREAM ], FD_GRPC_STATUS_UNAUTHENTICATED, "signature does not verify", 1 );
  RUN_UNTIL( b0->eof );
  FD_TEST( ctx->metrics.auth[ FD_METRICS_ENUM_YUCACL_OUTCOME_V_FAIL_IDX ]==1UL );
  FD_TEST( ctx->metrics.disconnect_reason[ FD_METRICS_ENUM_YUCACL_DISCONNECT_V_AUTH_FAIL_IDX ]==1UL );
  FD_TEST( ctx->metrics.auth[ FD_METRICS_ENUM_YUCACL_OUTCOME_V_OK_IDX ]==1UL );

  /* Auth failure: a challenge of the wrong size is not signed */
  connect_session( b0 );
  ulong sign_cnt   = test_sign_cnt;
  ulong stream_cnt = b0->call_cnt[ METHOD_STREAM ];
  srv_challenge( b0, "challenge-short" );
  RUN_UNTIL( b0->eof );
  FD_TEST( test_sign_cnt==sign_cnt && b0->call_cnt[ METHOD_STREAM ]==stream_cnt );
  FD_TEST( ctx->metrics.auth[ FD_METRICS_ENUM_YUCACL_OUTCOME_V_FAIL_IDX ]==2UL );

  /* Auth failure: GetAuthChallenge refused */
  connect_session( b0 );
  srv_trailers( b0, b0->call[ METHOD_CHALLENGE ], FD_GRPC_STATUS_RESOURCE_EXHAUSTED, "too many outstanding challenges", 1 );
  RUN_UNTIL( b0->eof );
  FD_TEST( ctx->metrics.auth[ FD_METRICS_ENUM_YUCACL_OUTCOME_V_FAIL_IDX ]==3UL );
  FD_TEST( ctx->metrics.disconnect_reason[ FD_METRICS_ENUM_YUCACL_DISCONNECT_V_AUTH_FAIL_IDX ]==3UL );

  /* The backoff doubled with each close since the session was live
     (the silence, then three refusals), up to its cap: the fourth
     waited [1/2,1) s, as the third did */
  FD_TEST( ctx->session[ 0 ].backoff_lg==FD_YUCACL_BACKOFF_LG_MAX );
  FD_TEST( ctx->session[ 0 ].backoff_until>=test_now+(FD_YUCACL_BACKOFF_NS<<FD_YUCACL_BACKOFF_LG_MAX)/2L &&
           ctx->session[ 0 ].backoff_until< test_now+(FD_YUCACL_BACKOFF_NS<<FD_YUCACL_BACKOFF_LG_MAX) );

  /* A GetAuthChallenge with no answer in 5 s */
  connect_session( b0 );
  advance( FD_YUCACL_REQUEST_NS-1L ); RUN_FOR( 64UL );
  FD_TEST( state( b0 )==FD_YUCACL_STATE_AUTHENTICATING );
  advance( 1L );
  RUN_UNTIL( b0->eof );
  FD_TEST( ctx->metrics.disconnect_reason[ FD_METRICS_ENUM_YUCACL_DISCONNECT_V_TIMEOUT_IDX ]==1UL );

  /* Silence before the session goes live: the proof unanswered, 6 s
     from the connect */
  connect_session( b0 );
  long connect_ts = test_now;
  prove( b0 );
  advance( FD_YUCACL_SILENCE_NS-1L ); RUN_FOR( 64UL );
  FD_TEST( state( b0 )==FD_YUCACL_STATE_AUTHENTICATING );
  advance( 1L );
  RUN_UNTIL( b0->eof );
  FD_TEST( test_now==connect_ts+FD_YUCACL_SILENCE_NS );
  FD_TEST( ctx->metrics.disconnect_reason[ FD_METRICS_ENUM_YUCACL_DISCONNECT_V_SILENCE_IDX ]==2UL );

  /* A live session the builder ends.  Its challenge, answered again on
     the call still open once the session is live, is counted and
     dropped: not signed again, no second scheduler stream. */
  connect_session( b0 );
  char ch0[ sizeof(challenge) ];
  challenge_of( b0, ch0 );
  yuca_api_AuthChallengeResponse again = yuca_api_AuthChallengeResponse_init_zero;
  fd_cstr_ncpy( again.challenge_to_sign, ch0, sizeof(again.challenge_to_sign) );
  sign_cnt   = test_sign_cnt;
  stream_cnt = b0->call_cnt[ METHOD_STREAM ];
  srv_headers( b0, b0->call[ METHOD_CHALLENGE ] );
  srv_message( b0, b0->call[ METHOD_CHALLENGE ], &yuca_api_AuthChallengeResponse_msg, &again );
  RUN_UNTIL( b0->call_cnt[ METHOD_STREAM ]==stream_cnt+1UL );
  srv_headers( b0, b0->call[ METHOD_STREAM ] );
  srv_send( b0, 0, 0U );
  RUN_UNTIL( state( b0 )==FD_YUCACL_STATE_LIVE );
  srv_message( b0, b0->call[ METHOD_CHALLENGE ], &yuca_api_AuthChallengeResponse_msg, &again );
  RUN_FOR( 64UL );
  FD_TEST( test_sign_cnt==sign_cnt+1UL && b0->call_cnt[ METHOD_STREAM ]==stream_cnt+1UL );
  FD_TEST( ctx->metrics.malformed==1UL && state( b0 )==FD_YUCACL_STATE_LIVE );
  srv_trailers( b0, b0->call[ METHOD_CHALLENGE ], FD_GRPC_STATUS_OK, NULL, 0 );
  RUN_FOR( 64UL );
  FD_TEST( state( b0 )==FD_YUCACL_STATE_LIVE );
  FD_TEST( ctx->session[ 0 ].backoff_lg==0U );
  srv_trailers( b0, b0->call[ METHOD_STREAM ], FD_GRPC_STATUS_ABORTED, "replaced by a newer session of this validator", 0 );
  RUN_UNTIL( b0->eof );
  FD_TEST( ctx->metrics.disconnect_reason[ FD_METRICS_ENUM_YUCACL_DISCONNECT_V_STREAM_END_IDX ]==1UL );
  FD_TEST( ctx->metrics.auth[ FD_METRICS_ENUM_YUCACL_OUTCOME_V_OK_IDX ]==2UL );

  /* A config call with no answer in 5 s */
  connect_session( b0 );
  prove( b0 );
  ulong config_cnt = b0->call_cnt[ METHOD_CONFIG ];
  srv_headers( b0, b0->call[ METHOD_STREAM ] );
  srv_send( b0, 0, 0U );
  RUN_UNTIL( b0->call_cnt[ METHOD_CONFIG ]==config_cnt+1UL );
  advance( 2000000000L ); srv_send( b0, 0, 0U ); RUN_FOR( 64UL );
  advance( 2000000000L ); srv_send( b0, 0, 0U ); RUN_FOR( 64UL );
  advance(  999999999L );                    RUN_FOR( 64UL );
  FD_TEST( state( b0 )==FD_YUCACL_STATE_LIVE );
  advance( 1L );
  RUN_UNTIL( b0->eof );
  FD_TEST( ctx->metrics.disconnect_reason[ FD_METRICS_ENUM_YUCACL_DISCONNECT_V_TIMEOUT_IDX ]==2UL );

  /* The builder closes the connection */
  connect_session( b0 );
  srv_reset( b0 );
  RUN_UNTIL( state( b0 )==FD_YUCACL_STATE_DISCONNECTED );
  FD_TEST( ctx->metrics.disconnect_reason[ FD_METRICS_ENUM_YUCACL_DISCONNECT_V_IO_IDX ]==1UL );

  /* set-identity, twice: to key B while a challenge is answered but
     not read yet (the answer is never signed), then back to key A
     while the session under B is live */
  fd_yucacl_client_keyswitch( ctx );
  FD_TEST( !ctx->halted && fd_keyswitch_state_query( ks )==FD_KEYSWITCH_STATE_UNLOCKED );
  connect_session( b0 );
  srv_challenge( b0, challenge );
  ulong ok_cnt = ctx->metrics.auth[ FD_METRICS_ENUM_YUCACL_OUTCOME_V_OK_IDX ];
  sign_cnt     = test_sign_cnt;
  stream_cnt   = b0->call_cnt[ METHOD_STREAM ];
  for( ulong k=0UL; k<2UL; k++ ) {
    uchar const * public_new = k ? public_a : public_b;
    char          b58_new[ FD_BASE58_ENCODED_32_SZ ];
    fd_base58_encode_32( public_new, NULL, b58_new );

    /* a leader state kept, of the old identity (no builder's: no
       session is active) */
    fd_yucacl_leader_state_t ls_old = { .slot = 300UL+k, .slot_end_ns = test_now + 60000000000L };
    pack_state( &ls_old );
    FD_TEST( ctx->leader_state.slot==300UL+k );

    fd_memcpy( ks->bytes, public_new, 32UL );
    fd_keyswitch_state( ks, FD_KEYSWITCH_STATE_SWITCH_PENDING );
    fd_yucacl_client_keyswitch( ctx );
    FD_TEST( fd_keyswitch_state_query( ks )==FD_KEYSWITCH_STATE_COMPLETED );
    /* the leader state of the old identity is forgotten */
    FD_TEST( ctx->leader_state.slot==ULONG_MAX && !ctx->leader_pending );
    FD_TEST( ctx->halted && state( b0 )==FD_YUCACL_STATE_DISCONNECTED );
    FD_TEST( ctx->metrics.disconnect_reason[ FD_METRICS_ENUM_YUCACL_DISCONNECT_V_KEYSWITCH_IDX ]==k+1UL );
    FD_TEST( fd_memeq( ctx->identity, public_new, 32UL ) && !strcmp( ctx->identity_b58, b58_new ) );
    RUN_UNTIL( b0->eof );

    /* Halted: no connect and no signature, however long it lasts */
    FD_TEST( fd_yucacl_client_next_deadline( ctx, test_now )==LONG_MAX );
    advance( 30L*FD_YUCACL_SILENCE_NS );
    RUN_FOR( 256UL );
    FD_TEST( !srv_accept( b0 ) && state( b0 )==FD_YUCACL_STATE_DISCONNECTED );
    FD_TEST( test_sign_cnt==sign_cnt && b0->call_cnt[ METHOD_STREAM ]==stream_cnt );

    /* The sign tile takes the new key, then the unhalt: a connect at
       once, and a proof of the new identity signed by the new key,
       accepted */
    uchar public_signer[ 32 ];
    test_key( k ? 0x40 : 0x60, public_signer );
    FD_TEST( fd_memeq( public_signer, public_new, 32UL ) );
    fd_keyswitch_state( ks, FD_KEYSWITCH_STATE_UNHALT_PENDING );
    fd_yucacl_client_keyswitch( ctx );
    FD_TEST( fd_keyswitch_state_query( ks )==FD_KEYSWITCH_STATE_COMPLETED );
    FD_TEST( !ctx->halted && ctx->session[ 0 ].backoff_until==test_now && !ctx->next_step_deadline );
    connect_session( b0 );
    prove( b0 );
    srv_headers( b0, b0->call[ METHOD_STREAM ] );
    srv_send( b0, 0, 0U );
    RUN_UNTIL( state( b0 )==FD_YUCACL_STATE_LIVE );
    FD_TEST( ctx->metrics.auth[ FD_METRICS_ENUM_YUCACL_OUTCOME_V_OK_IDX ]==ok_cnt+k+1UL );
    sign_cnt   = test_sign_cnt;
    stream_cnt = b0->call_cnt[ METHOD_STREAM ];
  }
  FD_TEST( ctx->metrics.disconnect_reason[ FD_METRICS_ENUM_YUCACL_DISCONNECT_V_AUTH_FAIL_IDX ]==3UL );
  srv_trailers( b0, b0->call[ METHOD_STREAM ], FD_GRPC_STATUS_ABORTED, "replaced by a newer session of this validator", 0 );
  RUN_UNTIL( b0->eof );
  FD_TEST( state( b0 )==FD_YUCACL_STATE_DISCONNECTED );

  /* No builder: the connect fails */
  /* No builder: the connect fails */
  FD_TEST( !close( b0->listen ) );
  advance( ctx->session[ 0 ].backoff_until-test_now );
  RUN_UNTIL( ctx->metrics.disconnect_reason[ FD_METRICS_ENUM_YUCACL_DISCONNECT_V_CONNECT_FAIL_IDX ]==1UL );
  FD_TEST( state( b0 )==FD_YUCACL_STATE_DISCONNECTED );

  FD_TEST( ctx->metrics.malformed==1UL ); /* the challenge answered twice */
  FD_TEST( ctx->metrics.connect[ 0 ]==12UL && !ctx->metrics.connect[ 1 ] );
  ulong disconnect_cnt = 0UL;
  for( ulong r=0UL; r<FD_METRICS_ENUM_YUCACL_DISCONNECT_CNT; r++ ) disconnect_cnt += ctx->metrics.disconnect_reason[ r ];
  FD_TEST( ctx->metrics.disconnect[ 0 ]==disconnect_cnt && disconnect_cnt==13UL && !ctx->metrics.disconnect[ 1 ] );
  FD_TEST( ctx->active_idx==ULONG_MAX && !ctx->metrics.active_switch && !ctx->metrics.both_active );

  /* Two builders: the active session ************************************/

  srv_open( b0 );
  srv_open( b1 );
  client_new( 2UL );

  /* Both connect at once.  Live, a session is not active before its
     config; healthy, the primary that says it builds is active and the
     secondary, a standby, is not */
  b0->standby = 0;
  b1->standby = 1;
  connect_session( b0 );
  connect_session( b1 );
  prove( b0 );
  prove( b1 );
  go_live( b0 );
  RUN_UNTIL( ctx->active_idx==0UL );
  go_live( b1 );
  RUN_FOR( 64UL );
  FD_TEST( ctx->active_idx==0UL && ctx->last_active_idx==0UL );
  FD_TEST( !ctx->metrics.active_switch && !ctx->metrics.both_active && !ctx->both_active );

  /* Gossip advertises the active builder's TPU, the shred tiles send to
     its receiver, the standby's ignored */
  fanout_new();
  fanout();
  FD_TEST( advert()==9001UL && receiver()==8001UL );
  FD_TEST( fd_yucacl_tpu_advert( ctx )==FD_YUCACL_ADVERT_BUILDER );

  /* The leader state goes to the active builder only: a new slot, then
     the same slot from the step */
  ulong sent_cnt = ls_cnt( LS_SENT );
  fd_yucacl_leader_state_t ls400 = { .slot = 400UL, .slot_end_ns = test_now + 400000000L, .slot_cu_budget_remaining = 4000U };
  pack_state( &ls400 );
  ls400.slot_cu_budget_remaining = 3000U;
  pack_state( &ls400 );
  RUN_UNTIL( ls_cnt( LS_SENT )==sent_cnt+2UL );
  RUN_FOR( 64UL );
  FD_TEST( srv_leader_states( b0, &got )==2UL && got.slot==400UL && got.slot_cu_budget_remaining==3000U );
  FD_TEST( !srv_leader_states( b1, &got ) );

  /* The builders swap roles: the primary turns standby (no active
     session), then the secondary turns active (a switch) */
  heartbeat( b0, 1, ULONG_MAX );
  FD_TEST( !ctx->metrics.active_switch );
  fanout(); /* no active builder: no receivers, the TPU stays through the grace */
  FD_TEST( !fanout_frag[ 0 ] && receiver()==0UL && fd_yucacl_fanout_deadline( ctx )==test_now+FD_YUCACL_TPU_GRACE_NS );
  heartbeat( b1, 0, 1UL );
  FD_TEST( ctx->metrics.active_switch==1UL && !ctx->both_active );
  FD_TEST( state( b0 )==FD_YUCACL_STATE_HEALTHY );
  fanout(); /* the TPU went from the primary's to the secondary's, never to our own */
  FD_TEST( advert()==9101UL && receiver()==8002UL && fd_yucacl_fanout_deadline( ctx )==LONG_MAX );

  /* Mid-slot, the switch leaves the slot under way to no builder: the
     new active builder gets none of its states, a later one included,
     and the old one nothing more; the new one builds from the next
     leader slot.  A batch it sends for the slot under way is refused */
  RUN_FOR( 64UL );
  FD_TEST( !ctx->leader_owned && !ctx->leader_pending );
  ulong not_owned_cnt = ls_cnt( LS_NOT_OWNED );
  ls400.slot_cu_budget_remaining = 2000U;
  pack_state( &ls400 );
  RUN_FOR( 64UL );
  FD_TEST( !srv_leader_states( b0, &got ) && !srv_leader_states( b1, &got ) && !ctx->leader_pending );
  FD_TEST( ls_cnt( LS_NOT_OWNED )==not_owned_cnt+1UL && ls_cnt( LS_SENT )==sent_cnt+2UL );
  fd_yucacl_leader_state_t ls401 = { .slot = 401UL, .slot_end_ns = test_now + 400000000L, .slot_cu_budget_remaining = 4000U };
  pack_state( &ls401 );
  RUN_UNTIL( srv_leader_states( b1, &got )==1UL );
  FD_TEST( got.slot==401UL && ctx->leader_owned && ls_cnt( LS_SENT )==sent_cnt+3UL );
  RUN_FOR( 64UL );
  FD_TEST( !srv_leader_states( b0, &got ) );

  /* A switch at a window boundary, between slot 401's end and 402
     opening: 402 is the new builder's once pack is in the generation of
     the switch; a slot pack opened before it took the switch (an older
     generation) is no builder's, nor one pack opened with the block
     its own */
  heartbeat( b1, 1, ULONG_MAX );
  heartbeat( b0, 0, 0UL );
  FD_TEST( ctx->active_idx==0UL && !ctx->leader_owned );
  fd_yucacl_leader_state_t ls402 = { .slot = 402UL, .slot_end_ns = test_now + 400000000L, .slot_cu_budget_remaining = 4000U };
  pack_state( &ls402 );
  RUN_UNTIL( srv_leader_states( b0, &got )==1UL );
  FD_TEST( got.slot==402UL && ctx->leader_owned );
  fd_yucacl_leader_state_t ls403 = { .slot = 403UL, .slot_end_ns = test_now + 400000000L, .owned = 1, .ownership_gen = (ushort)( ctx->ownership_gen-1U ) };
  fd_yucacl_client_leader_state( ctx, &ls403, 0L );
  fd_yucacl_leader_state_t ls404 = { .slot = 404UL, .slot_end_ns = test_now + 400000000L, .owned = 0, .ownership_gen = ctx->ownership_gen };
  fd_yucacl_client_leader_state( ctx, &ls404, 0L );
  RUN_FOR( 64UL );
  FD_TEST( !srv_leader_states( b0, &got ) && !srv_leader_states( b1, &got ) && !ctx->leader_owned );
  FD_TEST( ls_cnt( LS_NOT_OWNED )==not_owned_cnt+3UL );
  heartbeat( b0, 1, ULONG_MAX );
  heartbeat( b1, 0, 1UL );
  FD_TEST( ctx->active_idx==1UL );

  /* Both say they build: the primary wins, counted once while it lasts */
  heartbeat( b0, 0, 0UL );
  FD_TEST( ctx->both_active && ctx->metrics.both_active==1UL && ctx->metrics.active_switch==4UL );
  advance( 2000000000L ); srv_send( b0, 0, 0U ); srv_send( b1, 0, 0U ); RUN_FOR( 64UL );
  FD_TEST( ctx->active_idx==0UL && ctx->metrics.both_active==1UL );

  /* The primary dies: the secondary, building, is active at once; the
     secondary's session is untouched */
  fanout();
  FD_TEST( advert()==9001UL && receiver()==8001UL );
  srv_reset( b0 );
  RUN_UNTIL( state( b0 )==FD_YUCACL_STATE_DISCONNECTED );
  FD_TEST( ctx->active_idx==1UL && ctx->metrics.active_switch==5UL && !ctx->both_active );
  fanout(); /* straight to the secondary */
  FD_TEST( advert()==9101UL && receiver()==8002UL );
  FD_TEST( state( b1 )==FD_YUCACL_STATE_HEALTHY );
  FD_TEST( ctx->metrics.disconnect[ 0 ]==1UL && !ctx->metrics.disconnect[ 1 ] );

  /* The primary reconnects on its own backoff, the secondary still
     live: both build again, the primary wins */
  connect_session( b0 );
  prove( b0 );
  go_live( b0 );
  RUN_UNTIL( ctx->active_idx==0UL );
  FD_TEST( ctx->metrics.active_switch==6UL && ctx->metrics.both_active==2UL );
  FD_TEST( ctx->metrics.connect[ 0 ]==2UL && ctx->metrics.connect[ 1 ]==1UL );

  /* The secondary dies and reconnects, a standby: the primary stays
     active throughout */
  srv_reset( b1 );
  RUN_UNTIL( state( b1 )==FD_YUCACL_STATE_DISCONNECTED );
  FD_TEST( ctx->active_idx==0UL && !ctx->both_active && state( b0 )==FD_YUCACL_STATE_HEALTHY );
  b1->standby = 1;
  connect_session( b1 );
  prove( b1 );
  go_live( b1 );
  RUN_FOR( 64UL );
  FD_TEST( ctx->active_idx==0UL && ctx->metrics.active_switch==6UL && ctx->metrics.both_active==2UL );
  FD_TEST( ctx->metrics.connect[ 0 ]==2UL && ctx->metrics.connect[ 1 ]==2UL );
  FD_TEST( ctx->metrics.disconnect[ 0 ]==1UL && ctx->metrics.disconnect[ 1 ]==1UL );

  /* Both standby: both healthy, none active; 5 s later, and not
     before, gossip goes back to our own TPU */
  fanout();
  FD_TEST( advert()==9001UL && receiver()==8001UL );
  heartbeat( b0, 1, ULONG_MAX );
  FD_TEST( state( b0 )==FD_YUCACL_STATE_HEALTHY && state( b1 )==FD_YUCACL_STATE_HEALTHY );
  FD_TEST( ctx->metrics.active_switch==6UL );
  fanout();
  FD_TEST( !fanout_frag[ 0 ] && receiver()==0UL );
  fd_yucacl_metrics_write( ctx );
  FD_TEST( !FD_MGAUGE_GET( YUCACL, TPU_GRACE_NANOS ) && !FD_MGAUGE_GET( YUCACL, HEALTHY ) );
  advance( FD_YUCACL_TPU_GRACE_NS-1L );
  fanout();
  FD_TEST( !fanout_frag[ 0 ] && !fanout_frag[ 1 ] && !ctx->metrics.tpu_grace_expired );
  fd_yucacl_metrics_write( ctx );
  FD_TEST( FD_MGAUGE_GET( YUCACL, TPU_GRACE_NANOS )==(ulong)( FD_YUCACL_TPU_GRACE_NS-1L ) );
  advance( 1L );
  fanout();
  FD_TEST( advert()==0UL && !fanout_frag[ 1 ] && ctx->metrics.tpu_grace_expired==1UL );
  FD_TEST( fd_yucacl_tpu_advert( ctx )==FD_YUCACL_ADVERT_OWN );
  fd_yucacl_metrics_write( ctx );
  FD_TEST( !FD_MGAUGE_GET( YUCACL, TPU_GRACE_NANOS ) );
  srv_send( b0, 0, 0U ); srv_send( b1, 0, 0U ); RUN_FOR( 64UL ); /* heartbeats keep both sessions */

  /* set-identity, both builders saying they build: it closes both
     sessions (no session is active, and the secondary never was on the
     way), halts, and redoes both under the new identity */
  heartbeat( b0, 0, 0UL );
  heartbeat( b1, 0, 0UL );
  FD_TEST( ctx->both_active && ctx->metrics.both_active==3UL && ctx->metrics.active_switch==6UL );
  ulong ks_cnt   = ctx->metrics.disconnect_reason[ FD_METRICS_ENUM_YUCACL_DISCONNECT_V_KEYSWITCH_IDX ];
  sign_cnt = test_sign_cnt;
  fd_memcpy( ks->bytes, public_b, 32UL );
  fd_keyswitch_state( ks, FD_KEYSWITCH_STATE_SWITCH_PENDING );
  fd_yucacl_client_keyswitch( ctx );
  FD_TEST( fd_keyswitch_state_query( ks )==FD_KEYSWITCH_STATE_COMPLETED && ctx->halted );
  FD_TEST( state( b0 )==FD_YUCACL_STATE_DISCONNECTED && state( b1 )==FD_YUCACL_STATE_DISCONNECTED );
  FD_TEST( ctx->metrics.disconnect_reason[ FD_METRICS_ENUM_YUCACL_DISCONNECT_V_KEYSWITCH_IDX ]==ks_cnt+2UL );
  FD_TEST( ctx->active_idx==ULONG_MAX && ctx->metrics.active_switch==6UL );
  RUN_UNTIL( b0->eof && b1->eof );
  FD_TEST( fd_yucacl_client_next_deadline( ctx, test_now )==LONG_MAX );
  advance( 30L*FD_YUCACL_SILENCE_NS );
  RUN_FOR( 256UL );
  FD_TEST( !srv_accept( b0 ) && !srv_accept( b1 ) && test_sign_cnt==sign_cnt );

  uchar public_signer[ 32 ];
  test_key( 0x60, public_signer );
  FD_TEST( fd_memeq( public_signer, public_b, 32UL ) );
  fd_keyswitch_state( ks, FD_KEYSWITCH_STATE_UNHALT_PENDING );
  fd_yucacl_client_keyswitch( ctx );
  FD_TEST( fd_keyswitch_state_query( ks )==FD_KEYSWITCH_STATE_COMPLETED && !ctx->halted );
  FD_TEST( ctx->session[ 0 ].backoff_until==test_now && ctx->session[ 1 ].backoff_until==test_now );
  connect_session( b0 );
  connect_session( b1 );
  prove( b0 );
  prove( b1 );
  go_live( b0 );
  go_live( b1 );
  RUN_UNTIL( ctx->active_idx==0UL && ctx->both_active );
  FD_TEST( ctx->metrics.active_switch==6UL && ctx->metrics.both_active==4UL );
  FD_TEST( ctx->metrics.connect[ 0 ]==3UL && ctx->metrics.connect[ 1 ]==3UL );
  FD_TEST( !ctx->metrics.malformed );

  /* Bundles *********************************************************/

  /* Both sessions open their two ForwardBundles streams, each with its
     own proof as the first message */
  RUN_UNTIL( srv_pending( b0, METHOD_BUNDLES )==2UL && srv_pending( b1, METHOD_BUNDLES )==2UL );
  uint bs[ 2 ][ 2 ];
  for( ulong i=0UL; i<2UL; i++ ) {
    for( ulong k=0UL; k<2UL; k++ ) {
      bs[ i ][ k ] = srv_next_bundles( &srvs[ i ], &fbm );
      FD_TEST( bs[ i ][ k ] && fbm.which_msg==yuca_api_ForwardBundlesMessage_auth_proof_tag );
      check_proof( &srvs[ i ], &fbm.msg.auth_proof );
    }
    FD_TEST( bs[ i ][ 0 ]!=bs[ i ][ 1 ] );
  }
  RUN_FOR( 64UL );
  FD_TEST( !srv_pending( b0, METHOD_BUNDLES ) && !srv_pending( b1, METHOD_BUNDLES ) ); /* bundle_streams of them */

  /* Bundles go to the active builder only, round robin over its
     streams, in order, whole: a small one, five transactions of the v0
     limit, five of the v1 limit (over DATA frames) */
  FD_TEST( ctx->active_idx==0UL );
  ulong sent0 = ctx->metrics.bundle_sent[ 0 ]+ctx->metrics.bundle_sent[ 1 ];
  fd_yucacl_bundle_push( ctx, bundle_make( 2UL, 1UL, 200UL         ) );
  FD_TEST( !ctx->bundle_queue[ ctx->bundle_head ].rx_ns ); /* its age unknown: neither field written */
  bundle_make( 3UL, 5UL, FD_TXN_MTU_V0 );
  bundle.rx_ns          = test_now-7500000L; /* the bundle tile received it 7.5 ms ago, 1.2 ms after the Block Engine sent it */
  bundle.be_rx_delay_us = 1200U;
  fd_yucacl_bundle_push( ctx, &bundle );
  fd_yucacl_bundle_push( ctx, bundle_make( 4UL, 5UL, FD_TXN_MTU    ) );
  RUN_UNTIL( srv_pending( b0, METHOD_BUNDLES )==3UL );
  uint first = next_bundle( b0, 2UL, 1UL, 200UL );
  uint other = first==bs[ 0 ][ 0 ] ? bs[ 0 ][ 1 ] : bs[ 0 ][ 0 ];
  FD_TEST( first==bs[ 0 ][ 0 ] || first==bs[ 0 ][ 1 ] );
  FD_TEST( !fbm.msg.forwarded_bundle.be_rx_delay_us && !fbm.msg.forwarded_bundle.hold_us );
  FD_TEST( next_bundle( b0, 3UL, 5UL, FD_TXN_MTU_V0 )==other );
  FD_TEST( fbm.msg.forwarded_bundle.be_rx_delay_us==1200U && fbm.msg.forwarded_bundle.hold_us==7500U );
  FD_TEST( next_bundle( b0, 4UL, 5UL, FD_TXN_MTU    )==first );
  RUN_FOR( 64UL );
  FD_TEST( !srv_pending( b1, METHOD_BUNDLES ) && !ctx->bundle_cnt );
  FD_TEST( ctx->metrics.bundle_sent[ 0 ]+ctx->metrics.bundle_sent[ 1 ]==sent0+3UL );

  /* Malformed bundles are dropped */
  fd_yucacl_bundle_push( ctx, bundle_make( 5UL, 0UL, 200UL          ) );
  fd_yucacl_bundle_push( ctx, bundle_make( 6UL, 6UL, 200UL          ) );
  fd_yucacl_bundle_push( ctx, bundle_make( 7UL, 2UL, 0UL            ) );
  fd_yucacl_bundle_push( ctx, bundle_make( 8UL, 1UL, FD_TXN_MTU+1UL ) );
  FD_TEST( DROPPED( MALFORMED )==4UL && !ctx->bundle_cnt );

  /* A full queue evicts its oldest */
  for( ulong id=20UL; id<20UL+FD_YUCACL_BUNDLE_QUEUE_DEPTH+1UL; id++ ) fd_yucacl_bundle_push( ctx, bundle_make( id, 1UL, 200UL ) );
  FD_TEST( DROPPED( QUEUE_FULL )==1UL && ctx->bundle_cnt==FD_YUCACL_BUNDLE_QUEUE_DEPTH );
  RUN_UNTIL( srv_pending( b0, METHOD_BUNDLES )==FD_YUCACL_BUNDLE_QUEUE_DEPTH );
  for( ulong id=21UL; id<21UL+FD_YUCACL_BUNDLE_QUEUE_DEPTH; id++ ) next_bundle( b0, id, 1UL, 200UL );

  /* A Block Engine burst, as at the leader's slots, while the builder's
     connection WINDOW_UPDATE is a round trip away (the Yuca opens
     its 64 KiB connection window back as it reads): the bundles that
     fit what the window leaves past FD_YUCACL_BUNDLE_CONN_RESERVE go,
     each written as it comes, the queue takes the rest, none dropped;
     the window back, they all go, in order */
  RUN_FOR( 256UL ); /* the client has read the windows the builder opened */
  b0->hold_conn = 1;
  ulong evicted = DROPPED( QUEUE_FULL );
  ulong burst   = 128UL;
  for( ulong id=100UL; id<100UL+burst; id++ ) {
    fd_yucacl_bundle_push( ctx, bundle_make( id, 3UL, 700UL ) );
    RUN_FOR( 4UL );
  }
  RUN_FOR( 256UL );
  ulong in_flight = srv_pending( b0, METHOD_BUNDLES );
  ulong msg_sz    = b0->msgs[ b0->msg_cnt-1UL ].sz+5UL; /* its gRPC prefix counts against the window */
  FD_TEST( in_flight==(65535UL-FD_YUCACL_BUNDLE_CONN_RESERVE)/msg_sz );
  FD_TEST( DROPPED( QUEUE_FULL )==evicted && ctx->bundle_cnt==burst-in_flight );
  srv_conn_open( b0 );
  RUN_UNTIL( srv_pending( b0, METHOD_BUNDLES )==burst );
  for( ulong id=100UL; id<100UL+burst; id++ ) next_bundle( b0, id, 3UL, 700UL );
  FD_TEST( !ctx->bundle_cnt && DROPPED( QUEUE_FULL )==evicted );

  /* The builder holds one stream (opens no window of it): its 64 KiB
     window takes 3 more bundles of the v1 limit, then each bundle it
     cannot take is counted once and goes to the other one, in order */
  RUN_FOR( 256UL ); /* the client has read the windows the builder opened */
  b0->hold = other;
  ulong full0 = ctx->metrics.bundle_stream_full[ 0 ]+ctx->metrics.bundle_stream_full[ 1 ];
  for( ulong id=40UL; id<50UL; id++ ) {
    fd_yucacl_bundle_push( ctx, bundle_make( id, 5UL, FD_TXN_MTU ) );
    RUN_UNTIL( !ctx->bundle_cnt );
  }
  RUN_UNTIL( srv_pending( b0, METHOD_BUNDLES )==10UL );
  ulong on_held = 0UL;
  for( ulong id=40UL; id<50UL; id++ ) on_held += next_bundle( b0, id, 5UL, FD_TXN_MTU )==other;
  FD_TEST( on_held==3UL );
  FD_TEST( ctx->metrics.bundle_stream_full[ 0 ]+ctx->metrics.bundle_stream_full[ 1 ]>=full0+1UL );

  /* It holds both: the other's window takes 3 more, then the bundles
     wait.  The active builder turns standby: what waits stays, what
     comes is dropped; the other turns active: what waits goes to it, in
     order, and the old one gets nothing more */
  heartbeat( b1, 1, 0UL ); /* the secondary a standby, the primary active */
  b0->hold_bundles = 1;
  for( ulong id=50UL; id<56UL; id++ ) fd_yucacl_bundle_push( ctx, bundle_make( id, 5UL, FD_TXN_MTU ) );
  RUN_UNTIL( srv_pending( b0, METHOD_BUNDLES )==3UL );
  RUN_FOR( 256UL );
  FD_TEST( srv_pending( b0, METHOD_BUNDLES )==3UL && ctx->bundle_cnt==3UL );
  for( ulong id=50UL; id<53UL; id++ ) next_bundle( b0, id, 5UL, FD_TXN_MTU );
  ulong no_session = DROPPED( NO_SESSION );
  heartbeat( b0, 1, ULONG_MAX );
  FD_TEST( ctx->bundle_cnt==3UL );
  fd_yucacl_bundle_push( ctx, bundle_make( 60UL, 1UL, 200UL ) );
  FD_TEST( DROPPED( NO_SESSION )==no_session+1UL && ctx->bundle_cnt==3UL );
  heartbeat( b1, 0, 1UL );
  RUN_UNTIL( srv_pending( b1, METHOD_BUNDLES )==3UL );
  uint s1_first = 0U;
  for( ulong id=53UL; id<56UL; id++ ) {
    uint s = next_bundle( b1, id, 5UL, FD_TXN_MTU );
    FD_TEST( s==bs[ 1 ][ 0 ] || s==bs[ 1 ][ 1 ] );
    if( !s1_first ) s1_first = s;
  }
  RUN_FOR( 64UL );
  FD_TEST( !srv_pending( b0, METHOD_BUNDLES ) && !ctx->bundle_cnt );

  /* The new active builder ends one of its streams, with its ack: the
     session goes on, the bundles go to its other stream, and the stream
     opens again 1 s later, not before, with the session's proof */
  yuca_api_ForwardBundlesAck ack = { .bundles_received = 2UL };
  uint s1_other = s1_first==bs[ 1 ][ 0 ] ? bs[ 1 ][ 1 ] : bs[ 1 ][ 0 ];
  ulong ended = ctx->metrics.bundle_stream_ended[ 0 ]+ctx->metrics.bundle_stream_ended[ 1 ];
  srv_headers( b1, s1_first );
  srv_message( b1, s1_first, &yuca_api_ForwardBundlesAck_msg, &ack );
  srv_trailers( b1, s1_first, FD_GRPC_STATUS_OK, NULL, 0 );
  RUN_UNTIL( ctx->metrics.bundle_stream_ended[ 0 ]+ctx->metrics.bundle_stream_ended[ 1 ]==ended+1UL );
  FD_TEST( state( b1 )==FD_YUCACL_STATE_HEALTHY && ctx->active_idx==1UL );
  FD_TEST( fd_yucacl_bundle_deadline( ctx, test_now )==test_now+FD_YUCACL_BUNDLE_REOPEN_NS );
  fd_yucacl_bundle_push( ctx, bundle_make( 61UL, 1UL, 200UL ) );
  RUN_UNTIL( srv_pending( b1, METHOD_BUNDLES )==1UL );
  FD_TEST( next_bundle( b1, 61UL, 1UL, 200UL )==s1_other );
  ulong opened = b1->call_cnt[ METHOD_BUNDLES ];
  advance( FD_YUCACL_BUNDLE_REOPEN_NS-1L );
  RUN_FOR( 64UL );
  FD_TEST( b1->call_cnt[ METHOD_BUNDLES ]==opened );
  advance( 1L );
  RUN_UNTIL( srv_pending( b1, METHOD_BUNDLES )==1UL );
  FD_TEST( b1->call_cnt[ METHOD_BUNDLES ]==opened+1UL );
  FD_TEST( srv_next_bundles( b1, &fbm ) && fbm.which_msg==yuca_api_ForwardBundlesMessage_auth_proof_tag );
  check_proof( b1, &fbm.msg.auth_proof );

  /* The active builder dies: its streams are forgotten, no session is
     active, and a bundle is dropped */
  srv_reset( b1 );
  RUN_UNTIL( state( b1 )==FD_YUCACL_STATE_DISCONNECTED );
  for( ulong i=0UL; i<FD_YUCACL_BUNDLE_STREAM_MAX; i++ ) FD_TEST( !ctx->session[ 1 ].bundle_stream[ i ] );
  FD_TEST( ctx->active_idx==ULONG_MAX );
  no_session = DROPPED( NO_SESSION );
  fd_yucacl_bundle_push( ctx, bundle_make( 62UL, 1UL, 200UL ) );
  FD_TEST( DROPPED( NO_SESSION )==no_session+1UL );
  FD_TEST( !ctx->metrics.malformed );

  /* The builder's batches and their results *****************************/

  for( ulong i=0UL; i<FD_YUCACL_SESSION_MAX; i++ ) {
    if( ctx->session[ i ].tcp_sock>=0 ) FD_TEST( !close( ctx->session[ i ].tcp_sock ) );
    srv_reset( &srvs[ i ] );
  }
  client_new( 2UL );
  fanout_new();
  block_new();
  FD_TEST( ctx->session[ 0 ].scheduler_gen && ctx->session[ 1 ].scheduler_gen &&
           ctx->session[ 0 ].scheduler_gen!=ctx->session[ 1 ].scheduler_gen );
  b0->standby = 0;
  b1->standby = 1;
  connect_session( b0 );
  connect_session( b1 );
  prove( b0 );
  prove( b1 );
  go_live( b0 );
  RUN_UNTIL( ctx->active_idx==0UL );
  go_live( b1 );
  fd_yucacl_leader_state_t ls500 = { .slot = 500UL, .slot_end_ns = test_now + 400000000L, .slot_cu_budget_remaining = 4000U };
  pack_state( &ls500 );

  /* The active builder takes the block once gossip took its TPU, not
     before */
  FD_TEST( tile_credit( 0 ) );
  FD_TEST( !blk_status && fd_yucacl_tpu_advert( ctx )==FD_YUCACL_ADVERT_PENDING );
  FD_TEST( tile_credit( 0 ) && !blk_status );
  FD_TEST( !tile_credit( 1 ) );
  FD_TEST( blk_status==FD_YUCACL_STATUS_OVERRIDE_ACTIVE && ctx->metrics.takeover==1UL && !ctx->metrics.release );

  /* A message of 8 batches: four go to verify, four are answered by
     the tile (a vote is an ordinary transaction: upstream v26.11 has no
     simple vote classification) */
  tbatch_t * tbb;
  tbb = tb_add( 1U, 500UL, 1 ); tb_txn( tbb, 100UL ); tb_txn( tbb, 101UL ); tb_txn( tbb, 102UL );
  tbb = tb_add( 2U, 501UL, 0 ); tb_txn( tbb, 110UL );                      /* for a later slot: pack holds it */
  tbb = tb_add( 3U, 500UL, 0 ); tb_raw( tbb, (uchar const *)"garbage", 7UL ); /* verify fails it */
  tbb = tb_add( 4U, 499UL, 1 ); tb_txn( tbb, 120UL );                      /* stale */
  tbb = tb_add( 5U, 500UL, 1 );                                             /* empty */
  tbb = tb_add( 6U, 500UL, 1 ); for( ulong i=0UL; i<6UL; i++ ) tb_txn( tbb, 130UL+i );
  tbb = tb_add( 7U, 500UL, 0 ); tb_txn( tbb, 140UL ); tb_txn( tbb, 141UL ); /* not atomic */
  tbb = tb_add( 8U, 500UL, 1 ); tb_txn( tbb, 150UL ); tb_raw( tbb, sample_vote, sample_vote_sz );
  ulong rx0 = batch_rx_cnt();
  srv_batches( b0 );
  RUN_UNTIL( batch_rx_cnt()==rx0+4UL && ctx->pending_cnt==7UL );
  FD_TEST( BATCH_RX( STALE )==1UL && BATCH_RX( EMPTY )==1UL && BATCH_RX( MALFORMED )==1UL &&
           BATCH_RX( NOT_ATOMIC )==1UL );

  /* The message counted, the queued batches' transactions by their
     slot's end: 500's by its end, 501's unknown (no leader state yet) */
  FD_TEST( ctx->metrics.batch_msg_rx==1UL );
  FD_TEST( ctx->metrics.slot_ingress_txn[ FD_METRICS_ENUM_YUCACL_SLOT_END_V_BEFORE_END_IDX ]==6UL &&
           ctx->metrics.slot_ingress_txn[ FD_METRICS_ENUM_YUCACL_SLOT_END_V_UNKNOWN_IDX    ]==1UL &&
           !ctx->metrics.slot_ingress_txn[ FD_METRICS_ENUM_YUCACL_SLOT_END_V_AFTER_END_IDX ] );
  FD_TEST( fd_yucacl_ingress_current( ctx )==FD_METRICS_ENUM_YUCACL_CURRENT_INGRESS_V_BEFORE_END_IDX );
  FD_TEST( !ctx->metrics.atomic_batch_published );
  fd_yucacl_metrics_write( ctx );
  FD_TEST( FD_MGAUGE_GET( YUCACL, TXN_PENDING )==7UL && FD_MGAUGE_GET( YUCACL, CURRENT_SLOT_INGRESS_BEFORE_END )==1UL &&
           !FD_MGAUGE_GET( YUCACL, CURRENT_SLOT_INGRESS_NO_INGRESS ) );
  FD_TEST( FD_MCNT_GET( YUCACL, BATCH_MESSAGE_RX )==1UL && FD_MCNT_GET( YUCACL, SLOT_INGRESS_TXN_BEFORE_END )==6UL );

  tile_credit( 1 );
  check_verify( verify_next(), 0UL, 1U, 500UL, 0, 0, 3, 1, 100UL );
  check_verify( verify_next(), 0UL, 1U, 500UL, 0, 1, 3, 1, 101UL );
  check_verify( verify_next(), 0UL, 1U, 500UL, 0, 2, 3, 1, 102UL );
  check_verify( verify_next(), 0UL, 2U, 501UL, 0, 0, 1, 0, 110UL );
  check_verify( verify_next(), 0UL, 3U, 500UL, 0, 0, 1, 0, ULONG_MAX );
  check_verify( verify_next(), 0UL, 8U, 500UL, 0, 0, 2, 1, 150UL );
  fd_txn_m_t const * vote = verify_next();
  FD_TEST( vote && vote->source_tpu==FD_TXN_M_TPU_SOURCE_YUCA && vote->yucacl.seq_id==8U && vote->yucacl.batch_idx==1 &&
           vote->txn_t_sz && vote->payload_sz==sample_vote_sz && fd_memeq( fd_txn_m_payload_const( vote ), sample_vote, sample_vote_sz ) );
  FD_TEST( !verify_next() && !ctx->pending_cnt );
  FD_TEST( BATCH_RX( PUBLISHED )==4UL && ctx->metrics.txn_published==7UL );
  FD_TEST( ctx->metrics.atomic_batch_published==2UL ); /* batches 1 and 8 */

  ulong n;
  RUN_UNTIL( (n = srv_results( b0 )) );
  FD_TEST( n==4UL );
  tres_t const * t;
  t = tres_find( n, 4U ); FD_TEST( !t->committed && t->nc.which_reason==yuca_types_NotCommitted_scheduling_error_tag &&
                                   t->nc.reason.scheduling_error==yuca_types_SchedulingError_OUTSIDE_LEADER_SLOT );
  t = tres_find( n, 5U ); FD_TEST( !t->committed && t->nc.which_reason==yuca_types_NotCommitted_deserialization_error_tag &&
                                   t->nc.reason.deserialization_error.reason==yuca_types_DeserializationErrorReason_EMPTY );
  t = tres_find( n, 6U ); FD_TEST( !t->committed && t->nc.which_reason==yuca_types_NotCommitted_deserialization_error_tag &&
                                   t->nc.reason.deserialization_error.reason==yuca_types_DeserializationErrorReason_SANITIZE_ERROR );
  t = tres_find( n, 7U ); FD_TEST( !t->committed && t->nc.which_reason==yuca_types_NotCommitted_deserialization_error_tag &&
                                   t->nc.reason.deserialization_error.reason==yuca_types_DeserializationErrorReason_INCONSISTENT_BUNDLE );
  FD_TEST( ctx->metrics.result_sent[ FD_METRICS_ENUM_YUCACL_RESULT_V_DESERIALIZATION_IDX   ]==3UL );
  FD_TEST( ctx->metrics.result_sent[ FD_METRICS_ENUM_YUCACL_RESULT_V_SCHEDULING_ERROR_IDX ]==1UL );

  /* The standby builder's batch: not the one building the block */
  tbb = tb_add( 1U, 500UL, 1 ); tb_txn( tbb, 160UL );
  srv_batches( b1 );
  RUN_UNTIL( (n = srv_results( b1 )) );
  FD_TEST( n==1UL && tres[ 0 ].seq_id==1U && !tres[ 0 ].committed &&
           tres[ 0 ].nc.reason.scheduling_error==yuca_types_SchedulingError_OUTSIDE_LEADER_SLOT );
  FD_TEST( BATCH_RX( NOT_ACTIVE )==1UL && !ctx->pending_cnt );

  /* A message of 9 batches: dropped whole, nothing to answer */
  ulong malformed = ctx->metrics.malformed;
  for( uint s=0U; s<9U; s++ ) { tbb = tb_add( 30U+s, 500UL, 1 ); tb_txn( tbb, 300UL+s ); }
  srv_batches( b0 );
  RUN_UNTIL( ctx->metrics.malformed==malformed+1UL );
  RUN_FOR( 64UL );
  FD_TEST( !ctx->pending_cnt && !srv_results( b0 ) );

  /* What execle, motor and pack answer: each once, residence measured from
     the message's arrival, the queue time as pack measured it, ran and
     failed kept apart from never ran */
  advance( 1500000L );
  fd_yucacl_result_t res = fd_yucacl_result_base( 1U, ctx->session[ 0 ].scheduler_gen, 500UL, 3 );
  res.execution_success = 1;
  res.queue_us          = 200;
  res.not_ready_us      = 70;
  res.head_us           = 30;
  for( ulong i=0UL; i<3UL; i++ ) {
    res.consumed_cus[ i ] = 1000U+(uint)i;
    res.feepayer_balance[ i ] = 5000000UL+i;
    res.loaded_accounts_data_size[ i ] = 200U+(uint)i;
    res.sanitize_success[ i ] = 1;
  }
  fd_yucacl_result_enqueue( ctx, &res );
  fd_yucacl_result_enqueue( ctx, &res ); /* motor and execle both */
  fd_yucacl_result_t res2 = fd_yucacl_result_base( 2U, ctx->session[ 0 ].scheduler_gen, 501UL, 1 );
  fd_yucacl_result_mark_not_committed_txn_error( &res2, 0UL, yuca_types_TransactionErrorReason_INSUFFICIENT_FUNDS_FOR_FEE );
  fd_yucacl_result_mark_sanitize_success_all( &res2 );
  fd_yucacl_result_enqueue( ctx, &res2 );
  fd_yucacl_result_t res3 = fd_yucacl_result_deser_err( 3U, ctx->session[ 0 ].scheduler_gen, 500UL, 1, 0,
                                                        yuca_types_DeserializationErrorReason_SANITIZE_ERROR );
  fd_yucacl_result_enqueue( ctx, &res3 );
  fd_yucacl_result_t stale = fd_yucacl_result_base( 9U, 999, 500UL, 1 );
  fd_yucacl_result_enqueue( ctx, &stale );
  FD_TEST( ctx->metrics.result_dropped[ FD_METRICS_ENUM_YUCACL_RESULT_DROP_V_STALE_IDX ]==1UL );
  RUN_UNTIL( (n = srv_results( b0 )) );
  FD_TEST( n==3UL );
  t = tres_find( n, 1U );
  FD_TEST( t->committed && t->residence_us==1500U && t->queue_us==200U && t->txn_cnt==3UL );
  FD_TEST( t->not_ready_us==70U && t->head_us==30U );
  for( ulong i=0UL; i<3UL; i++ ) {
    FD_TEST( t->txn[ i ].cus_consumed==1000U+i && t->txn[ i ].feepayer_balance_lamports==5000000UL+i );
    FD_TEST( t->txn[ i ].loaded_accounts_data_size==200U+i && t->txn[ i ].execution_success );
  }
  t = tres_find( n, 2U );
  FD_TEST( !t->not_ready_us && !t->head_us );
  FD_TEST( !t->committed && t->residence_us==1500U && !t->queue_us && t->nc.which_reason==yuca_types_NotCommitted_transaction_error_tag &&
           t->nc.reason.transaction_error.index==0U &&
           t->nc.reason.transaction_error.reason==yuca_types_TransactionErrorReason_INSUFFICIENT_FUNDS_FOR_FEE );
  t = tres_find( n, 3U );
  FD_TEST( !t->committed && t->nc.which_reason==yuca_types_NotCommitted_deserialization_error_tag &&
           t->nc.reason.deserialization_error.reason==yuca_types_DeserializationErrorReason_SANITIZE_ERROR );
  FD_TEST( ctx->metrics.result_sent[ FD_METRICS_ENUM_YUCACL_RESULT_V_COMMITTED_IDX         ]==1UL );
  FD_TEST( ctx->metrics.result_sent[ FD_METRICS_ENUM_YUCACL_RESULT_V_TRANSACTION_ERROR_IDX ]==1UL );
  RUN_FOR( 64UL );
  FD_TEST( !srv_results( b0 ) );

  /* At most 64 a message, the rest in the next; no stamp, no residence */
  ulong msg_ok = ctx->metrics.result_msg[ FD_METRICS_ENUM_YUCACL_OUTCOME_V_OK_IDX ];
  for( uint s=0U; s<70U; s++ ) {
    fd_yucacl_result_t r = fd_yucacl_result_sched_err( 1000U+s, ctx->session[ 0 ].scheduler_gen, 500UL, 1, yuca_types_SchedulingError_CONTAINER_FULL );
    fd_yucacl_result_enqueue( ctx, &r );
  }
  RUN_UNTIL( (n = srv_results( b0 )) );
  FD_TEST( n==64UL && tres[ 0 ].seq_id==1000U && tres[ 63 ].seq_id==1063U && !tres[ 0 ].residence_us );
  RUN_UNTIL( (n = srv_results( b0 )) );
  FD_TEST( n==6UL && tres[ 0 ].seq_id==1064U && tres[ 5 ].seq_id==1069U );
  FD_TEST( ctx->metrics.result_msg[ FD_METRICS_ENUM_YUCACL_OUTCOME_V_OK_IDX ]==msg_ok+2UL );

  /* The builder turns standby: what it queued is dropped, pack is asked
     to retire its pending batches, and the block goes back only once
     pack acknowledged */
  tbb = tb_add( 20U, 500UL, 1 ); tb_txn( tbb, 200UL );
  srv_batches( b0 );
  RUN_UNTIL( ctx->pending_cnt==1UL );
  ulong retired = BATCH_RX( RETIRED );
  heartbeat( b0, 1, ULONG_MAX );
  FD_TEST( blk_status==(FD_YUCACL_STATUS_OVERRIDE_ACTIVE|FD_YUCACL_STATUS_RELEASING) );
  FD_TEST( blk_gen==((1UL<<1)|1UL) && ctx->ownership_gen==1 && !ctx->pending_cnt && BATCH_RX( RETIRED )==retired+1UL );
  FD_TEST( tile_credit( 1 ) && tile_credit( 1 ) );
  FD_TEST( blk_status==(FD_YUCACL_STATUS_OVERRIDE_ACTIVE|FD_YUCACL_STATUS_RELEASING) && !verify_next() );
  blk_gen = 1UL<<1; /* pack acknowledged */
  FD_TEST( !tile_credit( 1 ) );
  FD_TEST( !blk_status && ctx->metrics.release==1UL );

  /* The other builder turns active in the middle of slot 500: the slot
     is no builder's, so its batch for 500 is refused (OUTSIDE_LEADER_SLOT),
     it builds from the next slot */
  heartbeat( b1, 0, 1UL );
  FD_TEST( !ctx->leader_owned && ctx->leader_state.slot==500UL );
  tbb = tb_add( 1999U, 500UL, 1 ); tb_txn( tbb, 170UL );
  srv_batches( b1 );
  RUN_UNTIL( (n = srv_results( b1 )) );
  FD_TEST( n==1UL && tres[ 0 ].seq_id==1999U && !tres[ 0 ].committed &&
           tres[ 0 ].nc.reason.scheduling_error==yuca_types_SchedulingError_OUTSIDE_LEADER_SLOT );
  FD_TEST( BATCH_RX( NOT_OWNED )==1UL && !ctx->pending_cnt );

  /* It waits for gossip to take its TPU, queueing meanwhile its batches
     for the next slot, as much as verify's link holds */
  FD_TEST( tile_credit( 0 ) && !blk_status );
  ulong no_room = BATCH_RX( NO_ROOM );
  for( uint m=0U; m<26U; m++ ) {
    for( uint s=0U; s<8U; s++ ) {
      tbb = tb_add( 2000U+8U*m+s, 501UL, 1 );
      for( ulong i=0UL; i<5UL; i++ ) tb_raw( tbb, (uchar const *)"garbage", 7UL );
    }
    ulong before = batch_rx_cnt()+ctx->pending_cnt/5UL;
    srv_batches( b1 );
    RUN_UNTIL( batch_rx_cnt()+ctx->pending_cnt/5UL==before+8UL );
  }
  RUN_UNTIL( BATCH_RX( NO_ROOM )==no_room+4UL );
  FD_TEST( ctx->pending_cnt==1020UL );
  RUN_UNTIL( (n = srv_results( b1 )) );
  FD_TEST( n==4UL );
  for( ulong i=0UL; i<4UL; i++ ) FD_TEST( tres[ i ].seq_id>=2204U && tres[ i ].nc.reason.scheduling_error==yuca_types_SchedulingError_CONTAINER_FULL );
  FD_TEST( !verify_next() );

  /* Gossip took it: the block is the new builder's, its batches stamped
     with the new generation, in order, whole */
  FD_TEST( !tile_credit( 1 ) && blk_status==FD_YUCACL_STATUS_OVERRIDE_ACTIVE && ctx->metrics.takeover==2UL );
  ulong handed = 0UL;
  for( ulong k=0UL; k<64UL && handed<1020UL; k++ ) {
    fd_txn_m_t const * txnm;
    while( (txnm = verify_next()) ) {
      check_verify( txnm, 1UL, 2000U+(uint)( handed/5UL ), 501UL, 1, (uchar)( handed%5UL ), 5, 1, ULONG_MAX );
      handed++;
    }
    tile_credit( 1 );
  }
  FD_TEST( handed==1020UL && !ctx->pending_cnt );

  /* Runtime control: set-yucacl, get-yucacl *****************************/

  ctx->ctl = fd_yucacl_ctl_init( ctl_mem );

  /* get-yucacl: the status alone, nothing changed */
  ctl_run( &(fd_yucacl_ctl_req_t){ .cmd = 0UL } );
  FD_TEST( reply.ok && reply.enabled && reply.builder_cnt==2UL && reply.active==1UL );
  FD_TEST( reply.builder[ 0 ].state==FD_YUCACL_STATE_HEALTHY && reply.builder[ 0 ].standby );
  FD_TEST( reply.builder[ 1 ].state==FD_YUCACL_STATE_HEALTHY && !reply.builder[ 1 ].standby );
  FD_TEST( reply.builder[ 1 ].ip4==b1->addr.sin_addr.s_addr && reply.builder[ 1 ].port==b1->addr.sin_port );
  FD_TEST( reply.tpu_advert==FD_YUCACL_ADVERT_BUILDER && fd_ushort_bswap( reply.tpu.port )==9101 );

  /* set-yucacl --disable: both sessions close at once, none active; the
     block goes back to pack through the hand-back, once pack retired
     the builder's work; gossip advertises our own TPU at once, without
     the grace; the results owed to either builder and the bundles
     waiting are dropped */
  fd_yucacl_result_t owed = fd_yucacl_result_sched_err( 7U, ctx->session[ 1 ].scheduler_gen, 500UL, 1, yuca_types_SchedulingError_CONTAINER_FULL );
  fd_yucacl_result_enqueue( ctx, &owed );
  FD_TEST( ctx->session[ 1 ].result_cnt==1UL );
  ushort gen0 = ctx->session[ 0 ].scheduler_gen;
  ushort gen1 = ctx->session[ 1 ].scheduler_gen;
  ulong  ctl_closed = DISCONNECT( CONTROL );
  ulong  stale_cnt  = RESULT_STALE;
  ulong  closed_cnt = RESULT_DROP( SESSION_CLOSED );
  ulong  release    = ctx->metrics.release;
  ulong  grace      = ctx->metrics.tpu_grace_expired;
  ulong bundle_nosess = DROPPED( NO_SESSION );
  fd_yucacl_bundle_push( ctx, bundle_make( 900UL, 1UL, 100UL ) );
  FD_TEST( ctx->bundle_cnt==1UL );
  fd_yucacl_ctl_req_t req = ctl_enable( 0 );
  ctl_run( &req );
  FD_TEST( !ctx->bundle_cnt && DROPPED( NO_SESSION )==bundle_nosess+1UL );
  FD_TEST( reply.ok && !reply.enabled && !ctx->enabled );
  FD_TEST( reply.active==ULONG_MAX && ctx->active_idx==ULONG_MAX );
  FD_TEST( reply.builder[ 0 ].state==FD_YUCACL_STATE_DISCONNECTED && reply.builder[ 1 ].state==FD_YUCACL_STATE_DISCONNECTED );
  FD_TEST( DISCONNECT( CONTROL )==ctl_closed+2UL );
  FD_TEST( !ctx->session[ 1 ].result_cnt && RESULT_DROP( SESSION_CLOSED )==closed_cnt+1UL && RESULT_STALE==stale_cnt ); /* the close took it */
  FD_TEST( ctx->session[ 0 ].scheduler_gen!=gen0 && ctx->session[ 1 ].scheduler_gen!=gen1 );
  FD_TEST( blk_status==(FD_YUCACL_STATUS_OVERRIDE_ACTIVE|FD_YUCACL_STATUS_RELEASING) && (blk_gen&1UL) );
  fanout();
  FD_TEST( advert()==0UL && receiver()==0UL && ctx->metrics.tpu_grace_expired==grace );
  FD_TEST( fd_yucacl_tpu_advert( ctx )==FD_YUCACL_ADVERT_OWN );
  FD_TEST( tile_credit( 1 ) && blk_status==(FD_YUCACL_STATUS_OVERRIDE_ACTIVE|FD_YUCACL_STATUS_RELEASING) );
  blk_gen = (ulong)ctx->ownership_gen<<1; /* pack acknowledged */
  FD_TEST( !tile_credit( 1 ) && !blk_status && ctx->metrics.release==release+1UL );
  FD_TEST( !tile_credit( 1 ) && !blk_status ); /* it stays pack's */

  /* Disabled, nothing connects, however long */
  RUN_UNTIL( b0->eof && b1->eof );
  FD_TEST( fd_yucacl_client_next_deadline( ctx, test_now )==LONG_MAX );
  advance( 30L*FD_YUCACL_SILENCE_NS );
  RUN_FOR( 256UL );
  FD_TEST( !srv_accept( b0 ) && !srv_accept( b1 ) );
  /* ... and no warning that no session is healthy: none is expected */
  FD_TEST( !fd_yucacl_no_session_log( ctx, test_now ) && !fd_yucacl_no_session_log( ctx, test_now+2L*FD_YUCACL_NO_SESSION_LOG_NS ) );
  FD_TEST( !ctx->no_session_ts );
  ctl_run( &(fd_yucacl_ctl_req_t){ .cmd = 0UL } );
  FD_TEST( reply.ok && !reply.enabled && reply.active==ULONG_MAX && reply.tpu_advert==FD_YUCACL_ADVERT_OWN && !reply.tpu.l );
  ctl_run( &req ); /* disabling again changes nothing */
  FD_TEST( reply.ok && !reply.enabled && DISCONNECT( CONTROL )==ctl_closed+2UL );

  /* set-yucacl --enable: both connect at once, without the backoff; the
     active builder takes the block once gossip took its TPU */
  ulong takeover = ctx->metrics.takeover;
  req = ctl_enable( 1 );
  ctl_run( &req );
  FD_TEST( reply.ok && reply.enabled && ctx->enabled );
  FD_TEST( ctx->session[ 0 ].backoff_until==test_now && ctx->session[ 1 ].backoff_until==test_now );
  connect_session( b0 );
  connect_session( b1 );
  prove( b0 );
  prove( b1 );
  go_live( b0 );
  go_live( b1 );
  RUN_UNTIL( ctx->active_idx==1UL );
  FD_TEST( tile_credit( 0 ) && !blk_status );
  FD_TEST( !tile_credit( 1 ) && blk_status==FD_YUCACL_STATUS_OVERRIDE_ACTIVE && ctx->metrics.takeover==takeover+1UL );

  /* A builder's new address that is the other builder's is refused:
     nothing changes */
  ulong closed = ctx->metrics.disconnect[ 0 ];
  req = ctl_builder( 0UL, b1 );
  ctl_run( &req );
  FD_TEST( !reply.ok && strstr( reply.error, "the secondary builder already" ) );
  FD_TEST( reply.enabled && state( b0 )==FD_YUCACL_STATE_HEALTHY && ctx->metrics.disconnect[ 0 ]==closed );
  FD_TEST( ctx->session[ 0 ].builder_port==srvs[ 0 ].addr.sin_port );
  /* ... and so are the addresses boot refuses: 0.0.0.0, multicast,
     broadcast */
  static uint const bad_ip4[ 3 ] = { 0U, FD_IP4_ADDR( 239, 1, 2, 3 ), FD_IP4_ADDR( 255, 255, 255, 255 ) };
  for( ulong i=0UL; i<3UL; i++ ) {
    fd_yucacl_ctl_req_t bad = ctl_builder( 0UL, b0 );
    bad.ip4 = bad_ip4[ i ];
    ctl_run( &bad );
    FD_TEST( !reply.ok && strstr( reply.error, "is no builder address" ) && state( b0 )==FD_YUCACL_STATE_HEALTHY );
  }
  /* ... and so is the whole request, its --disable too */
  req.cmd |= FD_YUCACL_CTL_CMD_ENABLE;
  req.enable = 0UL;
  ctl_run( &req );
  FD_TEST( !reply.ok && ctx->enabled && state( b0 )==FD_YUCACL_STATE_HEALTHY );

  /* The primary moves: its session closes, the new address connects at
     once and proves; a new builder, so a new scheduler_gen and no
     config until its own; the secondary stays active throughout */
  int old_listen = b0->listen;
  srv_reset( b0 );
  srv_open( b0 );
  FD_TEST( !close( old_listen ) );
  gen0 = ctx->session[ 0 ].scheduler_gen;
  req  = ctl_builder( 0UL, b0 );
  ctl_run( &req );
  FD_TEST( reply.ok && ctx->session[ 0 ].builder_port==b0->addr.sin_port && !strcmp( reply.builder[ 0 ].url, req.url ) );
  FD_TEST( ctx->metrics.disconnect[ 0 ]==closed+1UL && DISCONNECT( CONTROL )==ctl_closed+3UL );
  FD_TEST( ctx->session[ 0 ].scheduler_gen!=gen0 && !ctx->session[ 0 ].config_ts );
  FD_TEST( ctx->session[ 0 ].backoff_until==test_now && ctx->active_idx==1UL );
  connect_session( b0 );
  prove( b0 );
  go_live( b0 );
  FD_TEST( ctx->active_idx==1UL && blk_status==FD_YUCACL_STATUS_OVERRIDE_ACTIVE );

  /* The same address again: the session reconnects, with a new
     scheduler_gen, as after any close */
  gen0 = ctx->session[ 0 ].scheduler_gen;
  ctl_run( &req );
  FD_TEST( reply.ok && state( b0 )==FD_YUCACL_STATE_DISCONNECTED && ctx->session[ 0 ].scheduler_gen!=gen0 );
  connect_session( b0 );
  prove( b0 );
  go_live( b0 );

  /* The active builder moves: the block goes back to pack and the TPU
     stays through the grace, as for any active builder going away */
  gen1 = ctx->session[ 1 ].scheduler_gen;
  old_listen = b1->listen;
  srv_reset( b1 );
  srv_open( b1 );
  FD_TEST( !close( old_listen ) );
  req = ctl_builder( 1UL, b1 );
  ctl_run( &req );
  FD_TEST( reply.ok && ctx->active_idx==ULONG_MAX && ctx->session[ 1 ].scheduler_gen!=gen1 );
  FD_TEST( blk_status==(FD_YUCACL_STATUS_OVERRIDE_ACTIVE|FD_YUCACL_STATUS_RELEASING) );
  FD_TEST( !ctx->adv_cfg ); /* the advert's config was the old builder's */
  fanout();
  FD_TEST( !fanout_frag[ 0 ] && receiver()==0UL ); /* the TPU stays through the grace */
  blk_gen = (ulong)ctx->ownership_gen<<1;
  FD_TEST( !tile_credit( 1 ) && !blk_status );
  connect_session( b1 );
  prove( b1 );
  go_live( b1 );
  RUN_UNTIL( ctx->active_idx==1UL );

  /* A client booted with one builder: set-yucacl adds the secondary */
  close_all();
  client_new( 1UL );
  ctx->ctl = fd_yucacl_ctl_init( ctl_mem );
  b0->standby = 0;
  connect_session( b0 );
  prove( b0 );
  go_live( b0 );
  RUN_UNTIL( ctx->active_idx==0UL );
  ctl_run( &(fd_yucacl_ctl_req_t){ .cmd = 0UL } );
  FD_TEST( reply.builder_cnt==1UL && !reply.builder[ 1 ].url[ 0 ] );
  req = ctl_builder( 1UL, b0 ); /* not the primary's address, though */
  ctl_run( &req );
  FD_TEST( !reply.ok && ctx->session_cnt==1UL && strstr( reply.error, "the primary builder already" ) );
  b1->standby = 0;
  req = ctl_builder( 1UL, b1 );
  ctl_run( &req );
  FD_TEST( reply.ok && reply.builder_cnt==2UL && ctx->session_cnt==2UL && ctx->session[ 1 ].scheduler_gen );
  FD_TEST( ctx->session[ 1 ].scheduler_gen!=ctx->session[ 0 ].scheduler_gen );
  connect_session( b1 );
  prove( b1 );
  go_live( b1 );
  RUN_UNTIL( ctx->both_active && ctx->active_idx==0UL ); /* both build: the primary */
  heartbeat( b0, 1, 1UL ); /* the primary turns standby: the added secondary builds */

  test_session_metrics();
  test_ping_before_handshake();
  test_result_dropped();
  test_ingress();
  test_block_builder();
  test_transport_metrics();
  test_local_txns();
  test_local_txn_window();
  test_local_txn_early();
  test_reclaim();
  test_slot_report();

  for( ulong i=0UL; i<FD_YUCACL_SESSION_MAX; i++ ) {
    if( ctx->session[ i ].tcp_sock<0 ) { srv_reset( &srvs[ i ] ); FD_TEST( !close( srvs[ i ].listen ) ); free( grpc_mem[ i ] ); continue; }
    FD_TEST( !close( ctx->session[ i ].tcp_sock ) );
    srv_reset( &srvs[ i ] );
    FD_TEST( !close( srvs[ i ].listen ) );
    free( grpc_mem[ i ] );
  }
  free( fd_keyswitch_delete( fd_keyswitch_leave( ks ) ) );
  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
