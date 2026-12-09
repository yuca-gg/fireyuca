/* test_yucacl_cmd: the set-yucacl and get-yucacl command lines
   (yucacl.c): the arguments, the request they make (an IPv4 address
   needs no resolver), what get-yucacl prints, and each refusal (in a
   child, as a refusal exits). */

#include "../../shared/fd_config.h"
#include "../../shared/fd_action.h"
#include "../../../disco/yucacl/fd_yucacl_ctl.h"
#include "../../../disco/topo/fd_topo.h"
#include "../../../util/net/fd_ip4.h"

#include <sys/wait.h>
#include <unistd.h>

void  set_yucacl_cmd_args( int * pargc, char *** pargv, args_t * args );
void  set_yucacl_req     ( args_t const * args, fd_yucacl_ctl_req_t * req );
void  get_yucacl_cmd_args( int * pargc, char *** pargv, args_t * args );
ulong get_yucacl_print   ( fd_yucacl_ctl_reply_t const * reply, char * out, ulong out_max );

/* Referenced by fdctl_shared's help/action machinery, unused here. */

char const * FD_APP_NAME    = "Firedancer";
char const * FD_BINARY_NAME = "firedancer";
action_t * ACTIONS[] = { NULL };
fd_topo_obj_callbacks_t * CALLBACKS[] = { NULL };
fd_topo_run_tile_t * TILES[] = { NULL };

static args_t args;

/* argv ends with a NULL, as main's does: fd_env_strip_cmdline_*
   writes NULL at argv[argc] after stripping. */

#define SET_ARGS( ... ) do {                                      \
    char * _argv[] = { __VA_ARGS__, NULL };                       \
    int    _argc   = (int)( sizeof(_argv)/sizeof(_argv[0]) ) - 1; \
    char ** _pargv = _argv;                                       \
    memset( &args, 0, sizeof(args) );                             \
    set_yucacl_cmd_args( &_argc, &_pargv, &args );                \
    FD_TEST( !_argc );                                            \
  } while(0)

/* refused runs fn in a child and checks it exits failing */

static void
refused( void (*fn)( void ) ) {
  pid_t pid = fork();
  FD_TEST( pid>=0 );
  if( !pid ) {
    fd_log_level_stderr_set( 5 ); /* the expected error, quiet */
    fn();
    _exit( 0 );
  }
  int status;
  FD_TEST( waitpid( pid, &status, 0 )==pid );
  FD_TEST( WIFEXITED( status ) && WEXITSTATUS( status ) );
}

static void none        ( void ) { SET_ARGS( (char *)"--name", (char *)"x" ); }
static void both        ( void ) { SET_ARGS( (char *)"--enable", (char *)"--disable" ); }
static void builder_only( void ) { SET_ARGS( (char *)"--enable", (char *)"--builder", (char *)"1" ); }
static void builder_two ( void ) { SET_ARGS( (char *)"--builder", (char *)"2", (char *)"--url", (char *)"10.0.0.1:9000" ); }
static void builder_neg ( void ) { SET_ARGS( (char *)"--builder", (char *)"-1", (char *)"--url", (char *)"10.0.0.1:9000" ); }
static void builder_text( void ) { SET_ARGS( (char *)"--builder", (char *)"one", (char *)"--url", (char *)"10.0.0.1:9000" ); }
static void extra       ( void ) { SET_ARGS( (char *)"--enable", (char *)"now" ); }
static void url_https   ( void ) {
  SET_ARGS( (char *)"--url", (char *)"https://10.0.0.1:9000" );
  fd_yucacl_ctl_req_t req; set_yucacl_req( &args, &req );
}
static void url_no_port ( void ) {
  SET_ARGS( (char *)"--url", (char *)"10.0.0.1" );
  fd_yucacl_ctl_req_t req; set_yucacl_req( &args, &req );
}
static void url_addr( char const * url ) {
  SET_ARGS( (char *)"--url", (char *)url );
  fd_yucacl_ctl_req_t req; set_yucacl_req( &args, &req );
}
static void url_any   ( void ) { url_addr( "0.0.0.0:9000"         ); }
static void url_mcast ( void ) { url_addr( "239.1.2.3:9000"       ); }
static void url_bcast ( void ) { url_addr( "255.255.255.255:9000" ); }
static void url_port0 ( void ) { url_addr( "10.0.0.1:0"           ); }
static void url_nohost( void ) { url_addr( ":9000"                ); }
static void get_extra   ( void ) {
  char * argv[] = { (char *)"--enable", NULL };
  int    argc   = 1;
  char ** pargv = argv;
  get_yucacl_cmd_args( &argc, &pargv, &args );
}

static void
test_set_args( void ) {
  fd_yucacl_ctl_req_t req;

  SET_ARGS( (char *)"--disable" );
  FD_TEST( !args.yucacl.enable && !args.yucacl.url && !args.yucacl.name[ 0 ] );
  set_yucacl_req( &args, &req );
  FD_TEST( req.cmd==FD_YUCACL_CTL_CMD_ENABLE && !req.enable );

  SET_ARGS( (char *)"--enable", (char *)"--builder", (char *)"1", (char *)"--url", (char *)"10.0.0.9:9000", (char *)"--name", (char *)"validator-a" );
  FD_TEST( args.yucacl.enable==1 && args.yucacl.builder==1UL && !strcmp( args.yucacl.name, "validator-a" ) );
  set_yucacl_req( &args, &req );
  FD_TEST( req.cmd==(FD_YUCACL_CTL_CMD_ENABLE|FD_YUCACL_CTL_CMD_BUILDER) && req.enable==1UL && req.builder==1UL );
  FD_TEST( req.ip4==FD_IP4_ADDR( 10, 0, 0, 9 ) && req.port==fd_ushort_bswap( 9000 ) );
  FD_TEST( !strcmp( req.host, "10.0.0.9" ) && !strcmp( req.url, "10.0.0.9:9000" ) );

  /* --builder defaults to the primary */
  SET_ARGS( (char *)"--url", (char *)"http://127.0.0.1:7000" );
  FD_TEST( args.yucacl.enable==-1 && args.yucacl.builder==0UL );
  set_yucacl_req( &args, &req );
  FD_TEST( req.cmd==FD_YUCACL_CTL_CMD_BUILDER && !req.builder );
  FD_TEST( req.ip4==FD_IP4_ADDR( 127, 0, 0, 1 ) && req.port==fd_ushort_bswap( 7000 ) && !strcmp( req.host, "127.0.0.1" ) );

  refused( none         );
  refused( both         );
  refused( builder_only );
  refused( builder_two  );
  refused( builder_neg  );
  refused( builder_text );
  refused( extra        );
  refused( url_https    );
  refused( url_no_port  );
  refused( url_any      );
  refused( url_mcast    );
  refused( url_bcast    );
  refused( url_port0    );
  refused( url_nohost   );
  refused( get_extra    );
  FD_LOG_NOTICE(( "pass: test_set_args" ));
}

static void
test_get_print( void ) {
  fd_yucacl_ctl_reply_t reply = {0};
  reply.ok          = 1UL;
  reply.enabled     = 1UL;
  reply.builder_cnt = 2UL;
  fd_cstr_ncpy( reply.builder[ 0 ].url, "builder-a:9000", sizeof(reply.builder[ 0 ].url) );
  reply.builder[ 0 ].ip4     = FD_IP4_ADDR( 10, 0, 0, 1 );
  reply.builder[ 0 ].port    = fd_ushort_bswap( 9000 );
  reply.builder[ 0 ].state   = (uchar)FD_YUCACL_STATE_HEALTHY;
  reply.builder[ 0 ].standby = 1;
  fd_cstr_ncpy( reply.builder[ 1 ].url, "10.0.0.2:9000", sizeof(reply.builder[ 1 ].url) );
  reply.builder[ 1 ].ip4     = FD_IP4_ADDR( 10, 0, 0, 2 );
  reply.builder[ 1 ].port    = fd_ushort_bswap( 9000 );
  reply.builder[ 1 ].state   = (uchar)FD_YUCACL_STATE_HEALTHY;
  reply.active      = 1UL;
  reply.tpu_advert  = FD_YUCACL_ADVERT_BUILDER;
  reply.tpu         = (fd_ip4_port_t){ .addr = FD_IP4_ADDR( 10, 0, 0, 7 ), .port = fd_ushort_bswap( 9101 ) };
  reply.tpu_fwd     = (fd_ip4_port_t){ .addr = FD_IP4_ADDR( 10, 0, 0, 7 ), .port = fd_ushort_bswap( 9102 ) };

  char out[ 4096 ];
  ulong len = get_yucacl_print( &reply, out, sizeof(out) );
  char const * want =
    "enabled=true\n"
    "url0=builder-a:9000\n" "addr0=10.0.0.1:9000\n" "state0=healthy\n" "standby0=true\n"
    "url1=10.0.0.2:9000\n"  "addr1=10.0.0.2:9000\n" "state1=healthy\n" "standby1=false\n"
    "active=1\n" "tpu_advert=builder\n" "tpu=10.0.0.7:9101\n" "tpu_fwd=10.0.0.7:9102\n";
  FD_TEST( len==strlen( want ) && !strcmp( out, want ) );

  /* Disabled, one builder, its session down */
  reply.enabled     = 0UL;
  reply.builder_cnt = 1UL;
  reply.builder[ 0 ].state   = (uchar)FD_YUCACL_STATE_DISCONNECTED;
  reply.builder[ 0 ].standby = 0;
  reply.builder[ 1 ] = (fd_yucacl_ctl_builder_t){0};
  reply.active      = ULONG_MAX;
  reply.tpu_advert  = FD_YUCACL_ADVERT_OWN;
  reply.tpu.l       = 0UL;
  reply.tpu_fwd.l   = 0UL;
  get_yucacl_print( &reply, out, sizeof(out) );
  want =
    "enabled=false\n"
    "url0=builder-a:9000\n" "addr0=10.0.0.1:9000\n" "state0=disconnected\n" "standby0=false\n"
    "url1=(unset)\n"
    "active=none\n" "tpu_advert=own\n" "tpu=own\n" "tpu_fwd=own\n";
  FD_TEST( !strcmp( out, want ) );
  FD_LOG_NOTICE(( "pass: test_get_print" ));
}

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );
  test_set_args();
  test_get_print();
  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
