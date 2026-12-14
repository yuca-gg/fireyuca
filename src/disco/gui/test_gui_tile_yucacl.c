/* test_gui_tile_yucacl: the gui tile takes an execle_poh microblock that
   carries a Yuca batch's result past its trailer as the one
   transaction it holds, as it takes any other microblock.  The gui
   itself is mocked: only the tile's parse is under test. */

#define FD_TILE_TEST
#define fd_gui_microblock_execution_end mock_execution_end
#include "fd_gui_tile.c"
#undef fd_gui_microblock_execution_end

static ulong mock_cnt;
static ulong mock_slot;
static ulong mock_txn_cnt;
static ulong mock_pack_txn_idx;

void
mock_execution_end( fd_gui_t *     gui FD_PARAM_UNUSED,
                    long           tspub_ns FD_PARAM_UNUSED,
                    ulong          bank_idx FD_PARAM_UNUSED,
                    ulong          slot,
                    ulong          txn_cnt,
                    fd_txn_p_t *   txns FD_PARAM_UNUSED,
                    ulong          pack_txn_idx,
                    fd_txn_ns_dt_t txn_ns_dt FD_PARAM_UNUSED,
                    long           exec_end_ticks FD_PARAM_UNUSED,
                    ulong          tips FD_PARAM_UNUSED,
                    ulong          bank_seq FD_PARAM_UNUSED,
                    long           now FD_PARAM_UNUSED ) {
  mock_cnt++;
  mock_slot         = slot;
  mock_txn_cnt      = txn_cnt;
  mock_pack_txn_idx = pack_txn_idx;
}

static fd_gui_ctx_t ctx[ 1 ];
static uchar        frag[ FD_EXECLE_POH_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));

static void
deliver( ulong slot,
         ulong sz ) {
  ulong sig = fd_disco_execle_sig( slot, 0UL );
  during_frag( ctx, 0UL, 0UL, sig, 0UL, sz, 0UL );
  after_frag( ctx, 0UL, 0UL, sig, sz, 0UL, 0UL, NULL );
}

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );
  (void)rlimit_file_cnt; (void)populate_allowed_seccomp; (void)populate_allowed_fds;
  (void)scratch_align; (void)scratch_footprint;
  (void)privileged_init; (void)unprivileged_init; (void)stem_run;

  ctx->in_kind[ 0 ]     = IN_KIND_EXECLE_POH;
  ctx->in_reliable[ 0 ] = 1;
  ctx->in[ 0 ].mem      = (fd_wksp_t *)frag;
  ctx->in[ 0 ].chunk0   = 0UL;
  ctx->in[ 0 ].wmark    = 0UL;
  ctx->in[ 0 ].mtu      = FD_EXECLE_POH_MTU;
  fd_clock_tile_init( ctx->clock );

  fd_microblock_trailer_t * trailer = (fd_microblock_trailer_t *)( frag+sizeof(fd_txn_p_t) );

  /* A microblock as any execle sends it. */
  memset( frag, 0, sizeof(frag) );
  trailer->pack_txn_idx = 7UL;
  deliver( 42UL, sizeof(fd_txn_p_t)+sizeof(fd_microblock_trailer_t) );
  FD_TEST( mock_cnt==1UL && mock_slot==42UL && mock_txn_cnt==1UL && mock_pack_txn_idx==7UL );

  /* A committed Yuca batch: its result after the trailer. */
  memset( frag, 0, sizeof(frag) );
  trailer->pack_txn_idx = 8UL;
  fd_yucacl_result_t res = fd_yucacl_result_base( 3U, 1, 43UL, 1 );
  ulong sz = fd_yucacl_microblock_attach_result( trailer, &res );
  FD_TEST( (sz-sizeof(fd_microblock_trailer_t))%sizeof(fd_txn_p_t) ); /* what the tile refused unstripped */
  deliver( 43UL, sz );
  FD_TEST( mock_cnt==2UL && mock_slot==43UL && mock_txn_cnt==1UL && mock_pack_txn_idx==8UL );

  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
