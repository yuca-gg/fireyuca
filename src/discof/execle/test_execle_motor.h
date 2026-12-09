#ifndef HEADER_fd_src_discof_execle_test_execle_motor_h
#define HEADER_fd_src_discof_execle_test_execle_motor_h

/* The motor tile as built (test_execle_motor.c), for the end to end
   test of test_execle_tile_yucacl: in its own translation unit, as the
   execle and motor tiles' static names collide. */

#include "../../disco/yucacl/fd_yucacl_result.h"

/* test_motor_new: a motor tile with the yucacl tile's links, leading
   slot, its execle in at [in_chunk0,in_wmark] of in_mem, its outs on
   wksp under tag. */

void
test_motor_new( fd_wksp_t * wksp,
                ulong       tag,
                void *      in_mem,
                ulong       in_chunk0,
                ulong       in_wmark,
                ulong       slot );

/* test_motor_frag hands motor the execle microblock (sig, chunk, sz)
   and returns what its returnable_frag did. */

int
test_motor_frag( ulong sig,
                 ulong chunk,
                 ulong sz );

/* test_motor_entry_cnt: the entries motor gave shred */

ulong
test_motor_entry_cnt( void );

/* test_motor_executed returns the signature of executed_txn report seq,
   its sig in *kind, NULL if not published.  test_motor_result returns
   result seq of poh_yucacl, NULL if not published. */

uchar const *
test_motor_executed( ulong   seq,
                     ulong * kind );

fd_yucacl_result_t const *
test_motor_result( ulong seq );

#endif /* HEADER_fd_src_discof_execle_test_execle_motor_h */
