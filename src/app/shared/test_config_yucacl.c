/* [tiles.yucacl]: its defaults, what the parser takes and refuses,
   what fd_config_validate refuses, and the builders redacted from both
   boot report renderings. */

#include "fd_config_private.h"
#include "fd_config_json.h"
#include "../../ballet/toml/fd_toml.h"

#include <sys/wait.h>
#include <unistd.h>

FD_IMPORT_CSTR( default_config, "src/app/firedancer/config/default.toml" );

static fd_config_t base[1]; /* default.toml, loaded and validated */
static fd_config_t cfg [1];

/* extract parses toml over a copy of base into cfg */

static int
extract( char const * toml ) {
  static uchar pod_mem[ 1UL<<16 ];
  static uchar scratch[ 4096 ];
  *cfg = *base;
  uchar * pod = fd_pod_join( fd_pod_new( pod_mem, sizeof(pod_mem) ) );
  FD_TEST( fd_toml_parse( toml, strlen( toml ), pod, scratch, sizeof(scratch), NULL )==FD_TOML_SUCCESS );
  return fd_config_extract_pod( pod, cfg )==cfg;
}

/* valid runs fd_config_validate on cfg in a child: it exits the
   process on an invalid config */

static int
valid( void ) {
  int pid = fork();
  FD_TEST( pid>=0 );
  if( !pid ) {
    fd_log_level_stderr_set( 5 ); /* the expected refusals stay quiet */
    fd_config_validate( cfg );
    _exit( 0 );
  }
  int status = 0;
  FD_TEST( waitpid( pid, &status, 0 )==pid );
  return WIFEXITED( status ) && !WEXITSTATUS( status );
}

/* builder_valid validates base with yucacl enabled and one builder */

static int
builder_valid( char const * url ) {
  *cfg = *base;
  cfg->tiles.yucacl.enabled      = 1;
  cfg->tiles.yucacl.builders_cnt = 1UL;
  fd_cstr_ncpy( cfg->tiles.yucacl.builders[ 0 ], url, sizeof(cfg->tiles.yucacl.builders[ 0 ]) );
  return valid();
}

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );

  fd_config_load( 0, default_config, strlen( default_config ), NULL, NULL, 0UL, NULL, 0UL, NULL, base, 0 );

  /* Off by default, no builder, four bundle streams */

  FD_TEST( !base->tiles.yucacl.enabled );
  FD_TEST( !base->tiles.yucacl.builders_cnt );
  FD_TEST( base->tiles.yucacl.bundle_streams==4U );

  /* The parser: one or two builders, bundle_streams a uint */

  FD_TEST( extract( "[tiles.yucacl]\n"
                    "  enabled = true\n"
                    "  builders = [\"10.0.0.1:1000\", \"http://builder.example.com:1001\"]\n"
                    "  bundle_streams = 2\n" ) );
  FD_TEST( cfg->tiles.yucacl.enabled );
  FD_TEST( cfg->tiles.yucacl.builders_cnt==2UL );
  FD_TEST( !strcmp( cfg->tiles.yucacl.builders[ 0 ], "10.0.0.1:1000"                   ) );
  FD_TEST( !strcmp( cfg->tiles.yucacl.builders[ 1 ], "http://builder.example.com:1001" ) );
  FD_TEST( cfg->tiles.yucacl.bundle_streams==2U );
  FD_TEST( valid() );

  FD_TEST( extract( "[tiles.yucacl]\n  builders = []\n" ) );
  FD_TEST( !cfg->tiles.yucacl.builders_cnt );

  FD_TEST( !extract( "[tiles.yucacl]\n  builders = [\"a:1\", \"b:1\", \"c:1\"]\n" ) ); /* too many */
  FD_TEST( !extract( "[tiles.yucacl]\n  builders = \"a:1\"\n"                      ) ); /* not an array */
  FD_TEST( !extract( "[tiles.yucacl]\n  builders = [1]\n"                          ) ); /* not a string */
  FD_TEST( !extract( "[tiles.yucacl]\n  bundle_streams = -1\n"                     ) );
  FD_TEST( !extract( "[tiles.yucacl]\n  bundle_streams = \"1\"\n"                  ) );
  FD_TEST( !extract( "[tiles.yucacl]\n  enabled = 1\n"                             ) );
  FD_TEST( !extract( "[tiles.yucacl]\n  builder = \"a:1\"\n"                       ) ); /* the old key */

  char toml[ 1024 ];
  char host[ FD_URL_MAX+1UL ];
  fd_memset( host, 'a', FD_URL_MAX ); host[ FD_URL_MAX ] = '\0';
  FD_TEST( fd_cstr_printf_check( toml, sizeof(toml), NULL, "[tiles.yucacl]\n  builders = [\"%s\"]\n", host ) );
  FD_TEST( !extract( toml ) ); /* too long */

  /* fd_config_validate */

  FD_TEST( builder_valid( "10.0.0.1:1000"             ) );
  FD_TEST( builder_valid( "builder.example.com:65535" ) );
  FD_TEST( builder_valid( "http://10.0.0.1:1000"      ) );
  FD_TEST( !builder_valid( ""                         ) );
  FD_TEST( !builder_valid( "10.0.0.1"                 ) ); /* no port */
  FD_TEST( !builder_valid( ":1000"                    ) ); /* no host */
  FD_TEST( !builder_valid( "10.0.0.1:0"               ) );
  FD_TEST( !builder_valid( "10.0.0.1:65536"           ) );
  FD_TEST( !builder_valid( "10.0.0.1:10x"             ) );
  FD_TEST( !builder_valid( "https://10.0.0.1:1000"    ) ); /* plaintext gRPC only */
  FD_TEST( !builder_valid( "https://10.0.0.1"         ) );

  FD_TEST( builder_valid( "10.0.0.1:1000" ) );
  cfg->tiles.yucacl.builders_cnt = 0UL;                         FD_TEST( !valid() ); /* enabled, no builder */
  FD_TEST( builder_valid( "10.0.0.1:1000" ) );
  cfg->tiles.yucacl.builders_cnt = 2UL;
  strcpy( cfg->tiles.yucacl.builders[ 1 ], "10.0.0.1:1000" );   FD_TEST( !valid() ); /* the same twice */
  strcpy( cfg->tiles.yucacl.builders[ 1 ], "10.0.0.2:1000" );   FD_TEST(  valid() );
  strcpy( cfg->tiles.yucacl.builders[ 1 ], "10.0.0.2"      );   FD_TEST( !valid() ); /* the secondary is checked too */
  strcpy( cfg->tiles.yucacl.builders[ 1 ], "10.0.0.2:1000" );
  cfg->tiles.yucacl.bundle_streams = 0U;                        FD_TEST( !valid() );
  cfg->tiles.yucacl.bundle_streams = 1U;                        FD_TEST(  valid() );
  cfg->tiles.yucacl.bundle_streams = 4U;                        FD_TEST(  valid() );
  cfg->tiles.yucacl.bundle_streams = 5U;                        FD_TEST( !valid() );
  cfg->tiles.yucacl.bundle_streams = 1U;
  cfg->firedancer.layout.enable_block_production = 0;          FD_TEST( !valid() ); /* not a leader */

  /* Off, nothing of it is checked but the duplicate */

  *cfg = *base;
  cfg->tiles.yucacl.bundle_streams = 0U;
  cfg->tiles.yucacl.builders_cnt   = 1UL;
  strcpy( cfg->tiles.yucacl.builders[ 0 ], "https://x" );
  cfg->firedancer.layout.enable_block_production = 0;
  FD_TEST( valid() );

  /* The builders are redacted from the boot report: the resolved
     config does not render them, the user's own file redacts them */

  FD_TEST( builder_valid( "secret-builder.example:1000" ) );
  static char json[ 262144 ];
  FD_TEST( fd_config_to_json( cfg, json, sizeof(json) ) );
  FD_TEST( !strstr( json, "secret-builder" ) );

  static char const user_toml[] =
    "[tiles.yucacl]\n"
    "  enabled = true\n"
    "  builders = [\"secret-builder.example:1000\", \"10.9.8.7:1001\"]\n"
    "  bundle_streams = 2\n";
  strcpy( cfg->user_config, user_toml );
  cfg->user_config_len = strlen( user_toml );
  FD_TEST( fd_config_user_toml_to_json( cfg, json, sizeof(json) ) );
  FD_TEST( !strstr( json, "secret-builder" ) );
  FD_TEST( !strstr( json, "10.9.8.7"       ) );
  FD_TEST(  strstr( json, "\"builders\""   ) );

  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
