/* The motor tile as built, for test_execle_tile_yucacl
   (test_execle_motor.h).  Its fd_tile_motor is renamed so the
   library's copy is never pulled in beside it. */

#define fd_tile_motor test_execle_fd_tile_motor
#include "../motor/fd_motor_tile.c"
#undef fd_tile_motor

#include "test_execle_motor.h"

#define TEST_MOTOR_DEPTH (16UL)
#define TEST_MOTOR_OUTS  (4UL) /* poh_shred, poh_replay, executed_txn, poh_yucacl */

static fd_motor_tile_t   motor[1] __attribute__((aligned(128)));
static fd_frag_meta_t *  motor_mcaches     [ TEST_MOTOR_OUTS ];
static ulong             motor_seqs        [ TEST_MOTOR_OUTS ];
static ulong             motor_depths      [ TEST_MOTOR_OUTS ];
static ulong             motor_cr_avail    [ TEST_MOTOR_OUTS ];
static int               motor_out_reliable[ TEST_MOTOR_OUTS ];
static ulong             motor_min_cr_avail;
static fd_stem_context_t motor_stem[1];

static fd_poh_out_t
test_motor_out( fd_wksp_t * wksp,
                ulong       tag,
                ulong       idx,
                ulong       mtu ) {
  void * mcache_mem = fd_wksp_alloc_laddr( wksp, fd_mcache_align(), fd_mcache_footprint( TEST_MOTOR_DEPTH, 0UL ), tag );
  FD_TEST( mcache_mem );
  motor_mcaches     [ idx ] = fd_mcache_join( fd_mcache_new( mcache_mem, TEST_MOTOR_DEPTH, 0UL, 0UL ) );
  motor_seqs        [ idx ] = 0UL;
  motor_depths      [ idx ] = TEST_MOTOR_DEPTH;
  motor_cr_avail    [ idx ] = ULONG_MAX;
  motor_out_reliable[ idx ] = 0;
  FD_TEST( motor_mcaches[ idx ] );
  ulong  data_sz    = fd_dcache_req_data_sz( mtu, TEST_MOTOR_DEPTH, 1UL, 1 );
  void * dcache_mem = fd_wksp_alloc_laddr( wksp, fd_dcache_align(), fd_dcache_footprint( data_sz, 0UL ), tag );
  void * dcache     = fd_dcache_join( fd_dcache_new( dcache_mem, data_sz, 0UL ) );
  FD_TEST( dcache );
  ulong chunk0 = fd_dcache_compact_chunk0( wksp, dcache );
  return (fd_poh_out_t){ .idx = idx, .mem = wksp, .chunk0 = chunk0, .wmark = fd_dcache_compact_wmark( wksp, dcache, mtu ), .chunk = chunk0 };
}

void
test_motor_new( fd_wksp_t * wksp,
                ulong       tag,
                void *      in_mem,
                ulong       in_chunk0,
                ulong       in_wmark,
                ulong       slot ) {
  fd_memset( motor, 0, sizeof(fd_motor_tile_t) );
  *motor->shred_out                = test_motor_out( wksp, tag, 0UL, FD_POH_SHRED_MTU                   );
  *motor->replay_out               = test_motor_out( wksp, tag, 1UL, sizeof(fd_poh_leader_slot_ended_t) );
  *motor->yucacl->executed_txn_out = test_motor_out( wksp, tag, 2UL, FD_TXN_SIGNATURE_SZ                );
  *motor->yucacl->result_out       = test_motor_out( wksp, tag, 3UL, sizeof(fd_yucacl_result_t)         );
  motor->in_kind[ 0 ]   = IN_KIND_EXECLE;
  motor->in[ 0 ].mem    = in_mem;
  motor->in[ 0 ].chunk0 = in_chunk0;
  motor->in[ 0 ].wmark  = in_wmark;
  motor->in[ 0 ].mtu    = FD_EXECLE_POH_MTU;
  motor->slot           = slot;
  motor->parent_slot    = slot-1UL;
  motor->startup_gate->started = 1;
  motor_min_cr_avail = ULONG_MAX;
  *motor_stem = (fd_stem_context_t){
    .mcaches             = motor_mcaches,
    .seqs                = motor_seqs,
    .depths              = motor_depths,
    .cr_avail            = motor_cr_avail,
    .min_cr_avail        = &motor_min_cr_avail,
    .cr_decrement_amount = 1UL,
    .out_reliable        = motor_out_reliable,
  };
}

int
test_motor_frag( ulong sig,
                 ulong chunk,
                 ulong sz ) {
  return returnable_frag( motor, 0UL, 0UL, sig, chunk, sz, 0UL, 0UL, 0UL, motor_stem );
}

ulong
test_motor_entry_cnt( void ) {
  return motor_seqs[ 0 ];
}

uchar const *
test_motor_executed( ulong   seq,
                     ulong * kind ) {
  fd_frag_meta_t const * meta = motor_mcaches[ 2 ] + fd_mcache_line_idx( seq, TEST_MOTOR_DEPTH );
  if( fd_frag_meta_seq_query( meta )!=seq ) return NULL;
  FD_TEST( meta->sz==FD_TXN_SIGNATURE_SZ );
  *kind = meta->sig;
  return fd_chunk_to_laddr_const( motor->yucacl->executed_txn_out->mem, meta->chunk );
}

fd_yucacl_result_t const *
test_motor_result( ulong seq ) {
  fd_frag_meta_t const * meta = motor_mcaches[ 3 ] + fd_mcache_line_idx( seq, TEST_MOTOR_DEPTH );
  if( fd_frag_meta_seq_query( meta )!=seq ) return NULL;
  FD_TEST( meta->sz==sizeof(fd_yucacl_result_t) );
  return fd_chunk_to_laddr_const( motor->yucacl->result_out->mem, meta->chunk );
}
