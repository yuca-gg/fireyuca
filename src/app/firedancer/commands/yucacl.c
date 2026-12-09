/* yucacl.c: the set-yucacl and get-yucacl commands, the yucacl tile's
   runtime control (src/disco/yucacl/fd_yucacl_ctl.h).
   Each attaches to a running validator's adminctl ring, as
   set-identity does, and has the admin tile hand its request to the
   yucacl tile.  A builder's new address is resolved here, IPv4 only, as
   the tile resolves [tiles.yucacl] builders at boot: the tile's sandbox
   holds no resolver. */

#define _GNU_SOURCE
#include "adminctl_client.h"
#include "../../shared/fd_config.h"
#include "../../shared/fd_action.h"
#include "../../../disco/yucacl/fd_yucacl_ctl.h"
#include "../../../disco/topo/fd_dns_resolve.h"
#include "../../../util/net/fd_ip4.h"

#include <stdio.h>  /* snprintf */
#include <unistd.h> /* STDOUT_FILENO */

#define SET_USAGE "set-yucacl [--enable|--disable] [--builder <0|1>] [--url <host:port>] [--name <name>]"

static void
yucacl_name_arg( int *    pargc,
                 char *** pargv,
                 args_t * args ) {
  char const * name = fd_env_strip_cmdline_cstr( pargc, pargv, "--name", NULL, NULL );
  if( FD_UNLIKELY( name ) ) fd_cstr_ncpy( args->yucacl.name, name, sizeof(args->yucacl.name) );
}

void
set_yucacl_cmd_args( int *    pargc,
                     char *** pargv,
                     args_t * args ) {
  yucacl_name_arg( pargc, pargv, args );
  int enable  = fd_env_strip_cmdline_contains( pargc, pargv, "--enable"  );
  int disable = fd_env_strip_cmdline_contains( pargc, pargv, "--disable" );
  if( FD_UNLIKELY( enable && disable ) ) FD_LOG_ERR(( "Cannot pass both --enable and --disable" ));
  args->yucacl.enable  = enable ? 1 : disable ? 0 : -1;
  char const * builder = fd_env_strip_cmdline_cstr( pargc, pargv, "--builder", NULL, NULL );
  args->yucacl.url     = fd_env_strip_cmdline_cstr( pargc, pargv, "--url",     NULL, NULL );
  if( FD_UNLIKELY( *pargc ) ) FD_LOG_ERR(( "Unexpected argument `%s`.  Usage: " SET_USAGE, (*pargv)[ 0 ] ));
  if( FD_UNLIKELY( args->yucacl.enable<0 && !args->yucacl.url ) ) FD_LOG_ERR(( "Nothing to change.  Usage: " SET_USAGE ));
  if( FD_UNLIKELY( !args->yucacl.url && builder ) ) FD_LOG_ERR(( "--builder needs --url.  Usage: " SET_USAGE ));
  if(      !builder               ) args->yucacl.builder = 0UL; /* the primary by default */
  else if( !strcmp( builder, "0" ) ) args->yucacl.builder = 0UL;
  else if( !strcmp( builder, "1" ) ) args->yucacl.builder = 1UL;
  else FD_LOG_ERR(( "--builder must be 0 (the primary) or 1 (the secondary), not `%s`", builder ));
}

/* set_yucacl_req fills req from args: the builder's address parsed,
   resolved and refused as [tiles.yucacl] builders are at boot
   (fd_config_validate and the tile's privileged_init). */

void
set_yucacl_req( args_t const *        args,
                fd_yucacl_ctl_req_t * req ) {
  memset( req, 0, sizeof(fd_yucacl_ctl_req_t) );
  if( args->yucacl.enable>=0 ) {
    req->cmd    |= FD_YUCACL_CTL_CMD_ENABLE;
    req->enable  = (ulong)args->yucacl.enable;
  }
  if( !args->yucacl.url ) return;
  char const * url = args->yucacl.url;
  if( FD_UNLIKELY( strlen( url )>=sizeof(req->url) ) ) FD_LOG_ERR(( "--url `%s` is too long", url ));
  int https;
  fd_dns_peer_parse( url, "--url", req->host, &req->port, &https );
  if( FD_UNLIKELY( https ) ) FD_LOG_ERR(( "--url `%s`: the builder speaks plaintext gRPC, not https", url ));
  if( FD_UNLIKELY( !fd_dns_resolve_address( req->host, &req->ip4 ) ) ) FD_LOG_ERR(( "--url `%s`: cannot resolve `%s`", url, req->host ));
  if( FD_UNLIKELY( !fd_yucacl_builder_addr_ok( req->ip4, req->port ) ) ) {
    FD_LOG_ERR(( "--url `%s`: " FD_IP4_ADDR_FMT " is no builder address (0.0.0.0, multicast or broadcast)", url, FD_IP4_ADDR_FMT_ARGS( req->ip4 ) ));
  }
  fd_cstr_ncpy( req->url, url, sizeof(req->url) );
  req->cmd     |= FD_YUCACL_CTL_CMD_BUILDER;
  req->builder  = args->yucacl.builder;
}

/* yucacl_send has the running validator apply req and returns its
   reply in msg */

static void
yucacl_send( args_t const *        args,
             config_t *            config,
             char const *          cmd,
             fd_yucacl_ctl_msg_t * msg ) {
  fd_adminctl_t * adminctl = adminctl_client_attach( config, args->yucacl.name );

  void * payload     = NULL;
  ulong  payload_max = 0UL;
  ulong  slot_idx    = fd_adminctl_reserve( adminctl, &payload, &payload_max );
  if( FD_UNLIKELY( slot_idx==ULONG_MAX ) ) {
    FD_LOG_ERR(( "Failed to process `%s` command as there are other pending commands that are being processed.  "
                 "Please wait for other commands to complete or forcefully terminate the other processes and "
                 "retry the command.", cmd ));
  }
  if( FD_UNLIKELY( sizeof(fd_yucacl_ctl_msg_t)>payload_max ) ) FD_LOG_ERR(( "adminctl %s payload too large", cmd ));
  msg->version = FD_YUCACL_CTL_MSG_VERSION;
  fd_memcpy( payload, msg, sizeof(fd_yucacl_ctl_msg_t) );
  fd_adminctl_publish( adminctl, slot_idx, FD_ADMINCTL_CMD_YUCACL, sizeof(fd_yucacl_ctl_msg_t) );

  ulong resp_sz = 0UL;
  ulong result  = fd_adminctl_wait_response( adminctl, slot_idx, msg, sizeof(fd_yucacl_ctl_msg_t), &resp_sz );
  switch( result ) {
    case FD_ADMINCTL_RESULT_SUCCESS:
      if( FD_UNLIKELY( resp_sz!=sizeof(fd_yucacl_ctl_msg_t) || msg->version!=FD_YUCACL_CTL_MSG_VERSION ) ) {
        FD_LOG_ERR(( "Failed to run `%s`: the running Firedancer process returned an unexpected response.  It is "
                     "possible that you are running the command from an older or newer version of Firedancer that is "
                     "no longer compatible.", cmd ));
      }
      return;
    case FD_ADMINCTL_RESULT_UNSUPPORTED:
      FD_LOG_ERR(( "Failed to run `%s`: the running validator has no yucacl tile ([tiles.yucacl] enabled is false).", cmd ));
    case FD_ADMINCTL_RESULT_UNKNOWN_COMMAND:
    case FD_ADMINCTL_RESULT_ABI_VERSION_MISMATCH:
    case FD_ADMINCTL_RESULT_ABI_SIZE_MISMATCH:
      FD_LOG_ERR(( "Failed to run `%s`: the command was not able to successfully communicate with the running "
                   "Firedancer process. It is possible that you are running the command from an older or newer "
                   "version of Firedancer that is no longer compatible.", cmd ));
    default:
      FD_LOG_ERR(( "Unexpected %s result %lu.  This can be a result of a version mismatch between the command and "
                   "the running Firedancer process.", cmd, result ));
  }
}

static char const *
builder_url( fd_yucacl_ctl_reply_t const * reply,
             ulong                         i ) {
  return i<reply->builder_cnt && reply->builder[ i ].url[ 0 ] ? reply->builder[ i ].url : "(unset)";
}

void
set_yucacl_cmd_fn( args_t *   args,
                   config_t * config ) {
  fd_yucacl_ctl_msg_t msg = {0};
  set_yucacl_req( args, &msg.req );
  yucacl_send( args, config, "set-yucacl", &msg );
  fd_yucacl_ctl_reply_t const * reply = &msg.reply;
  if( FD_UNLIKELY( !reply->ok ) ) {
    FD_LOG_ERR(( "Failed to update the yucacl configuration: %s", reply->error[ 0 ] ? reply->error : "unknown error" ));
  }
  FD_LOG_NOTICE(( "yucacl runtime configuration updated (enabled=%s, url0=%s, url1=%s)",
                  reply->enabled ? "true" : "false", builder_url( reply, 0UL ), builder_url( reply, 1UL ) ));
}

/* get_yucacl_print formats reply as get-yucacl prints it (enabled,
   url0, url1, then the sessions), one key=value a line.  Returns the
   length. */

static char const * const state_cstr[] = { "disconnected", "connecting", "authenticating", "live", "healthy" };
static char const * const advert_cstr[] = { "own", "pending", "builder" };

ulong
get_yucacl_print( fd_yucacl_ctl_reply_t const * reply,
                  char *                        out,
                  ulong                         out_max ) {
  ulong len = 0UL;
#define PRINT( ... ) do {                                                                       \
    int n = snprintf( out+len, out_max-len, __VA_ARGS__ );                                      \
    if( FD_UNLIKELY( n<0 || (ulong)n>=out_max-len ) ) FD_LOG_ERR(( "get-yucacl output too long" )); \
    len += (ulong)n;                                                                            \
  } while(0)
  PRINT( "enabled=%s\n", reply->enabled ? "true" : "false" );
  for( ulong i=0UL; i<FD_YUCACL_CTL_BUILDER_MAX; i++ ) {
    fd_yucacl_ctl_builder_t const * b = &reply->builder[ i ];
    PRINT( "url%lu=%s\n", i, builder_url( reply, i ) );
    if( i>=reply->builder_cnt ) continue;
    PRINT( "addr%lu=" FD_IP4_ADDR_FMT ":%hu\n", i, FD_IP4_ADDR_FMT_ARGS( b->ip4 ), fd_ushort_bswap( b->port ) );
    PRINT( "state%lu=%s\n", i, b->state<sizeof(state_cstr)/sizeof(state_cstr[0]) ? state_cstr[ b->state ] : "unknown" );
    PRINT( "standby%lu=%s\n", i, b->standby ? "true" : "false" );
  }
  if( reply->active<FD_YUCACL_CTL_BUILDER_MAX ) PRINT( "active=%lu\n", reply->active );
  else                                          PRINT( "active=none\n" );
  PRINT( "tpu_advert=%s\n", reply->tpu_advert<sizeof(advert_cstr)/sizeof(advert_cstr[0]) ? advert_cstr[ reply->tpu_advert ] : "unknown" );
  if( reply->tpu.addr ) {
    PRINT( "tpu=" FD_IP4_ADDR_FMT ":%hu\n",     FD_IP4_ADDR_FMT_ARGS( reply->tpu.addr     ), fd_ushort_bswap( reply->tpu.port     ) );
    PRINT( "tpu_fwd=" FD_IP4_ADDR_FMT ":%hu\n", FD_IP4_ADDR_FMT_ARGS( reply->tpu_fwd.addr ), fd_ushort_bswap( reply->tpu_fwd.port ) );
  } else {
    PRINT( "tpu=own\n" );
    PRINT( "tpu_fwd=own\n" );
  }
#undef PRINT
  return len;
}

void
get_yucacl_cmd_args( int *    pargc,
                     char *** pargv,
                     args_t * args ) {
  yucacl_name_arg( pargc, pargv, args );
  if( FD_UNLIKELY( *pargc ) ) FD_LOG_ERR(( "Unexpected argument `%s`.  Usage: get-yucacl [--name <name>]", (*pargv)[ 0 ] ));
}

void
get_yucacl_cmd_fn( args_t *   args,
                   config_t * config ) {
  fd_yucacl_ctl_msg_t msg = {0};
  yucacl_send( args, config, "get-yucacl", &msg );
  char out[ 4096 ];
  get_yucacl_print( &msg.reply, out, sizeof(out) );
  FD_LOG_STDOUT(( "%s", out ));
}

static void
yucacl_args_help( fd_action_help_t * help ) {
  fd_action_help_arg( help, "--name", "<name>", "Name of the validator instance to attach to, if more than one is\n"
                                                "running on this host" );
}

static void
set_yucacl_args_help( fd_action_help_t * help ) {
  fd_action_help_arg( help, "--enable",  NULL,       "Run the client: connect to the builders" );
  fd_action_help_arg( help, "--disable", NULL,       "Hold the client off: close both sessions, give the block back to\n"
                                                     "pack and advertise this validator's own TPU at once" );
  fd_action_help_arg( help, "--builder", "<0|1>",    "The builder --url sets: 0 the primary (the default), 1 the\n"
                                                     "secondary" );
  fd_action_help_arg( help, "--url",     "<host:port>", "The builder's new address, plaintext gRPC, resolved to IPv4 by\n"
                                                     "this command; refused if it is the other builder's" );
  yucacl_args_help( help );
}

action_t fd_action_set_yucacl = {
  .name           = "set-yucacl",
  .args           = set_yucacl_cmd_args,
  .fn             = set_yucacl_cmd_fn,
  .require_config = 0,
  .perm           = NULL,
  .description    = "Change the yucacl client of the running validator",
  .detail         = "Enables or disables the yucacl client of an already running validator, or\n"
                    "changes the address of one of its builders, without a restart.\n"
                    "\n"
                    "--disable closes both sessions with the builders and connects none until\n"
                    "--enable; the block goes back to pack and gossip advertises this validator's\n"
                    "own TPU at once.  --enable connects both at once.  --builder with --url closes\n"
                    "that builder's session and connects to the new address at once; with one\n"
                    "builder configured, --builder 1 adds the secondary.\n"
                    "\n"
                    "On success it prints the configuration now in force and exits 0.  The change\n"
                    "is live only: a restart takes [tiles.yucacl] again.\n"
                    "\n"
                    "This command does not start a validator; it attaches to one that is already\n"
                    "running.  With no arguments it discovers the running validator automatically.\n"
                    "If multiple validators are running, pass --name to select one.  If --config is\n"
                    "given, the validator is instead located from the configuration file.",
  .usage          = SET_USAGE,
  .args_help      = set_yucacl_args_help,
};

action_t fd_action_get_yucacl = {
  .name           = "get-yucacl",
  .args           = get_yucacl_cmd_args,
  .fn             = get_yucacl_cmd_fn,
  .require_config = 0,
  .perm           = NULL,
  .description    = "Show the yucacl client of the running validator",
  .detail         = "Prints, one key=value a line: whether the client is enabled; for each\n"
                    "builder its address as given (url0, url1), as resolved (addr), its session's\n"
                    "state and whether its last heartbeat said standby; the active builder; and the\n"
                    "TPU gossip advertises (own, pending: a builder's not yet taken by gossip, or\n"
                    "builder).\n"
                    "\n"
                    "This command does not start a validator; it attaches to one that is already\n"
                    "running.  With no arguments it discovers the running validator automatically.\n"
                    "If multiple validators are running, pass --name to select one.  If --config is\n"
                    "given, the validator is instead located from the configuration file.",
  .usage          = "get-yucacl [--name <name>]",
  .args_help      = yucacl_args_help,
};
