/* test_yucacl_ctl: the handshake of the yucacl tile's runtime control
   (fd_yucacl_ctl.h), the admin tile's side and the tile's, first step
   by step, then each on its own thread over many requests, every field
   of a request and of its reply written whole from its number, so a
   read torn by the other side shows. */

#include "fd_yucacl_ctl.h"
#include "../../util/fd_util.h"

#include <pthread.h>

static void
test_steps( void ) {
  static fd_yucacl_ctl_t mem[1];
  memset( mem, 0xa5, sizeof(mem) );
  fd_yucacl_ctl_t * ctl = fd_yucacl_ctl_init( mem );
  FD_TEST( ctl->state==FD_YUCACL_CTL_STATE_IDLE );
  FD_TEST( !fd_yucacl_ctl_pending( ctl ) );

  fd_yucacl_ctl_reply_t reply;
  FD_TEST( !fd_yucacl_ctl_reply_take( ctl, &reply ) );

  fd_yucacl_ctl_req_t req = { .cmd = FD_YUCACL_CTL_CMD_ENABLE|FD_YUCACL_CTL_CMD_BUILDER, .enable = 0UL, .builder = 1UL, .ip4 = 0x0100007fU, .port = 0x3412 };
  fd_cstr_ncpy( req.url,  "builder:4660", sizeof(req.url)  );
  fd_cstr_ncpy( req.host, "builder",      sizeof(req.host) );
  fd_yucacl_ctl_request( ctl, &req );
  FD_TEST( ctl->state==FD_YUCACL_CTL_STATE_REQUEST );
  FD_TEST( !fd_yucacl_ctl_reply_take( ctl, &reply ) ); /* not answered yet */

  fd_yucacl_ctl_req_t const * got = fd_yucacl_ctl_pending( ctl );
  FD_TEST( got && fd_memeq( got, &req, sizeof(req) ) );
  ctl->reply.ok          = 1UL;
  ctl->reply.enabled     = 0UL;
  ctl->reply.builder_cnt = 2UL;
  ctl->reply.active      = ULONG_MAX;
  fd_yucacl_ctl_done( ctl );
  FD_TEST( ctl->state==FD_YUCACL_CTL_STATE_DONE && !fd_yucacl_ctl_pending( ctl ) );

  FD_TEST( fd_yucacl_ctl_reply_take( ctl, &reply ) );
  FD_TEST( ctl->state==FD_YUCACL_CTL_STATE_IDLE );
  FD_TEST( reply.ok && !reply.enabled && reply.builder_cnt==2UL && reply.active==ULONG_MAX );
  FD_TEST( !fd_yucacl_ctl_reply_take( ctl, &reply ) );
  FD_LOG_NOTICE(( "pass: test_steps" ));
}

#define RACE_CNT (200000UL)

static fd_yucacl_ctl_t race_mem[1];

static void
req_fill( fd_yucacl_ctl_req_t * req,
          ulong                 n ) {
  req->cmd     = n;
  req->enable  = n;
  req->builder = n;
  memset( req->url,  (int)( n & 0xffUL ), sizeof(req->url)  );
  memset( req->host, (int)( n & 0xffUL ), sizeof(req->host) );
  req->ip4  = (uint)n;
  req->port = (ushort)n;
}

static int
req_check( fd_yucacl_ctl_req_t const * req,
           ulong                       n ) {
  if( req->cmd!=n || req->enable!=n || req->builder!=n || req->ip4!=(uint)n || req->port!=(ushort)n ) return 0;
  for( ulong i=0UL; i<sizeof(req->url);  i++ ) if( (uchar)req->url [ i ]!=(uchar)n ) return 0;
  for( ulong i=0UL; i<sizeof(req->host); i++ ) if( (uchar)req->host[ i ]!=(uchar)n ) return 0;
  return 1;
}

/* The yucacl tile's side: answers each request with its number */

static void *
tile_main( void * arg ) {
  (void)arg;
  fd_yucacl_ctl_t * ctl = race_mem;
  for( ulong n=0UL; n<RACE_CNT; ) {
    fd_yucacl_ctl_req_t const * req = fd_yucacl_ctl_pending( ctl );
    if( !req ) { FD_SPIN_PAUSE(); continue; }
    FD_TEST( req_check( req, n ) );
    fd_yucacl_ctl_reply_t * reply = &ctl->reply;
    reply->ok          = n;
    reply->enabled     = n;
    reply->builder_cnt = n;
    reply->active      = n;
    memset( reply->error, (int)( n & 0xffUL ), sizeof(reply->error) );
    memset( reply->builder, (int)( n & 0xffUL ), sizeof(reply->builder) );
    fd_yucacl_ctl_done( ctl );
    n++;
  }
  return NULL;
}

static void
test_race( void ) {
  fd_yucacl_ctl_t * ctl = fd_yucacl_ctl_init( race_mem );
  pthread_t tile;
  FD_TEST( !pthread_create( &tile, NULL, tile_main, NULL ) );
  for( ulong n=0UL; n<RACE_CNT; n++ ) {
    fd_yucacl_ctl_req_t req;
    req_fill( &req, n );
    fd_yucacl_ctl_request( ctl, &req );
    req_fill( &req, ~n ); /* the request was copied: the caller's buffer is free */
    fd_yucacl_ctl_reply_t reply;
    while( !fd_yucacl_ctl_reply_take( ctl, &reply ) ) FD_SPIN_PAUSE();
    FD_TEST( reply.ok==n && reply.enabled==n && reply.builder_cnt==n && reply.active==n );
    for( ulong i=0UL; i<sizeof(reply.error); i++ ) FD_TEST( (uchar)reply.error[ i ]==(uchar)n );
    uchar const * b = (uchar const *)reply.builder;
    for( ulong i=0UL; i<sizeof(reply.builder); i++ ) FD_TEST( b[ i ]==(uchar)n );
  }
  FD_TEST( !pthread_join( tile, NULL ) );
  FD_TEST( ctl->state==FD_YUCACL_CTL_STATE_IDLE );
  FD_LOG_NOTICE(( "pass: test_race (%lu requests)", RACE_CNT ));
}

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );
  test_steps();
  test_race();
  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
