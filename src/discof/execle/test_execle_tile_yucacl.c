/* test_execle_tile_yucacl: the result of each Yuca batch the execle
   tile executes (fd_execle_tile_yucacl.c), on the harness of
   test_execle_tile.c (fd_svm_mini, the execle tile as built), whose
   own tests this does not run.  A batch that fails is answered at once
   on execle_yucacl; one that commits carries its result after the
   trailer of its last microblock to motor. */

#define main test_execle_tile_main
#include "test_execle_tile.c"
#undef main

static fd_frag_meta_t * yucacl_mcache;
static uchar *          yucacl_dcache;
#define YUCACL_DEPTH (16UL)

/* test_yucacl_stem is test_stem with execle_yucacl as a third out */

static fd_stem_context_t *
test_yucacl_stem( fd_execle_tile_t *  ctx,
                  fd_stem_context_t * stem ) {
  static fd_frag_meta_t * mcaches[3];
  static ulong            seqs[3];
  static ulong            depths[3];
  static ulong            cr_avail[3];
  static ulong            min_cr_avail;
  static int              out_reliable[3];
  test_stem( ctx, stem );
  for( ulong i=0UL; i<2UL; i++ ) { mcaches[ i ] = stem->mcaches[ i ]; seqs[ i ] = stem->seqs[ i ]; depths[ i ] = stem->depths[ i ]; }
  mcaches[ ctx->out_yucacl->idx ] = yucacl_mcache;
  depths [ ctx->out_yucacl->idx ] = YUCACL_DEPTH;
  seqs   [ ctx->out_yucacl->idx ] = fd_mcache_seq_query( fd_mcache_seq_laddr_const( yucacl_mcache ) );
  cr_avail[0] = cr_avail[1] = cr_avail[2] = ULONG_MAX;
  min_cr_avail = ULONG_MAX;
  out_reliable[0] = out_reliable[1] = out_reliable[2] = 0;
  stem->mcaches      = mcaches;
  stem->seqs         = seqs;
  stem->depths       = depths;
  stem->cr_avail     = cr_avail;
  stem->min_cr_avail = &min_cr_avail;
  stem->out_reliable = out_reliable;
  return stem;
}

/* test_yucacl_env: test_env_create with execle_yucacl wired */

static test_env_t *
test_yucacl_env( void ) {
  test_env_t * env = test_env_create();
  void * mcache_mem = fd_wksp_alloc_laddr( env->mini->wksp, fd_mcache_align(), fd_mcache_footprint( YUCACL_DEPTH, 0UL ), TOPO_TAG );
  yucacl_mcache = fd_mcache_join( fd_mcache_new( mcache_mem, YUCACL_DEPTH, 0UL, 0UL ) );
  FD_TEST( yucacl_mcache );
  ulong data_sz = fd_dcache_req_data_sz( sizeof(fd_yucacl_result_t), YUCACL_DEPTH, 1UL, 1 );
  void * dcache_mem = fd_wksp_alloc_laddr( env->mini->wksp, fd_dcache_align(), fd_dcache_footprint( data_sz, 0UL ), TOPO_TAG );
  yucacl_dcache = fd_dcache_join( fd_dcache_new( dcache_mem, data_sz, 0UL ) );
  FD_TEST( yucacl_dcache );
  fd_execle_tile_t * ctx = env->execle;
  ctx->out_yucacl->idx    = 2UL;
  ctx->out_yucacl->mem    = env->mini->wksp;
  ctx->out_yucacl->chunk0 = fd_dcache_compact_chunk0( env->mini->wksp, yucacl_dcache );
  ctx->out_yucacl->wmark  = fd_dcache_compact_wmark ( env->mini->wksp, yucacl_dcache, sizeof(fd_yucacl_result_t) );
  ctx->out_yucacl->chunk  = ctx->out_yucacl->chunk0;
  return env;
}

/* test_yucacl_run is test_execle_run for a batch: seq_id, generation 7,
   atomic or not (an atomic one as a bundle) */

static void
test_yucacl_run( test_env_t * env,
                 fd_txn_p_t * txns,
                 ulong        txn_cnt,
                 uint         seq_id,
                 int          atomic ) {
  fd_bank_t * bank = fd_svm_mini_bank( env->mini, env->bank_idx );
  ulong in_chunk = env->execle->pack_in_chunk0;
  fd_txn_e_t * in_txn = fd_chunk_to_laddr( env->execle->pack_in_mem, in_chunk );
  for( ulong i=0UL; i<txn_cnt; i++ ) {
    fd_memset( &in_txn[ i ], 0, sizeof(fd_txn_e_t) );
    fd_memcpy( in_txn[ i ].txnp, &txns[ i ], sizeof(fd_txn_p_t) );
    in_txn[ i ].txnp->source_tpu = FD_TXN_M_TPU_SOURCE_YUCA;
    if( atomic ) in_txn[ i ].txnp->flags |= FD_TXN_P_FLAGS_BUNDLE;
    in_txn[ i ].yucacl = (fd_txn_yucacl_t){ .seq_id = seq_id, .scheduler_gen = 7, .batch_idx = (uchar)i, .revert_on_error = (uchar)atomic,
                                            .ord = seq_id+1000U, .queue_us = (ushort)( seq_id+2000U ),
                                            .not_ready_us = (ushort)( seq_id+3000U ), .head_us = (ushort)( seq_id+4000U ) }; /* pack numbers the batch and times its queue */
  }
  fd_microblock_execle_trailer_t * in_trailer = (fd_microblock_execle_trailer_t *)( in_txn+txn_cnt );
  *in_trailer = (fd_microblock_execle_trailer_t){ .bank_idx = env->bank_idx, .is_bundle = atomic };

  ulong sig = fd_disco_poh_sig( bank->f.slot, POH_PKT_TYPE_MICROBLOCK, env->execle->kind_id );
  ulong sz  = txn_cnt*sizeof(fd_txn_e_t) + sizeof(fd_microblock_execle_trailer_t);
  ulong seq = env->in_seq++;
  FD_TEST( !before_frag( env->execle, 0UL, seq, sig ) );
  during_frag( env->execle, 0UL, seq, sig, in_chunk, sz, 0UL );
  fd_stem_context_t stem[1];
  after_frag( env->execle, 0UL, seq, sig, sz, 0UL, (ulong)fd_frag_meta_ts_comp( fd_tickcount() ), test_yucacl_stem( env->execle, stem ) );
}

/* test_yucacl_published returns the result published on execle_yucacl
   at seq, NULL if none */

static fd_yucacl_result_t const *
test_yucacl_published( ulong seq ) {
  fd_frag_meta_t const * meta = yucacl_mcache + fd_mcache_line_idx( seq, YUCACL_DEPTH );
  if( fd_frag_meta_seq_query( meta )!=seq ) return NULL;
  FD_TEST( meta->sz==sizeof(fd_yucacl_result_t) );
  return fd_chunk_to_laddr_const( mini->wksp, meta->chunk );
}

/* test_yucacl_attached returns the result execle_poh frag seq carries, NULL if
   none */

static fd_yucacl_result_t const *
test_yucacl_attached( test_env_t * env,
                      ulong        seq ) {
  fd_frag_meta_t const * meta = test_out_poh_meta( seq );
  FD_TEST( fd_frag_meta_seq_query( meta )==seq );
  ulong sz = meta->sz;
  return fd_yucacl_microblock_strip_result( fd_chunk_to_laddr_const( env->execle->out_poh->mem, meta->chunk ), &sz );
}

static void
test_yucacl_fee( fd_bank_t * bank ) {
  fd_blockhash_info_t * info = (fd_blockhash_info_t *)fd_blockhashes_peek_last( &bank->f.block_hash_queue );
  FD_TEST( info );
  info->lamports_per_signature = 5000UL;
}

FD_UNIT_TEST( yucacl_single_committed ) {
  /* A batch that is not atomic commits: its result rides the microblock */
  test_env_t * env  = test_yucacl_env();
  fd_bank_t *  bank = fd_svm_mini_bank( env->mini, env->bank_idx );
  test_yucacl_fee( bank );
  fd_pubkey_t payer = { .ul = { 0xa1UL } };
  fd_pubkey_t to    = { .ul = { 0xa2UL } };
  test_fund_account( env, &payer, 1000000000UL );
  test_fund_account( env, &to,    10000000UL   ); /* rent exempt */
  fd_txn_p_t txn[1];
  test_build_system_transfer_txn( txn, bank, payer, to, 1000UL );
  test_yucacl_run( env, txn, 1UL, 41U, 0 );

  FD_TEST( !test_yucacl_published( 0UL ) );
  fd_frag_meta_t const * meta = test_out_poh_meta( 0UL );
  FD_TEST( meta->sz==sizeof(fd_txn_p_t)+sizeof(fd_microblock_trailer_t)+sizeof(fd_yucacl_result_t) );
  fd_yucacl_result_t const * res = test_yucacl_attached( env, 0UL );
  FD_TEST( res );
  FD_TEST( res->seq_id==41U && res->scheduler_gen==7 && res->slot==bank->f.slot && res->txn_cnt==1 );
  FD_TEST( res->execution_success && !res->transaction_err_cnt && res->sanitize_success[ 0 ] );
  FD_TEST( res->consumed_cus[ 0 ]>0U );
  FD_TEST( res->feepayer_balance[ 0 ]==1000000000UL-5000UL-1000UL );
  FD_TEST( res->feepayer_balance[ 0 ]==test_read_lamports( env, &payer ) );
  test_env_destroy( env );
}

FD_UNIT_TEST( yucacl_single_failed ) {
  /* Not committable (no fee payer): answered at once, not committed */
  test_env_t * env  = test_yucacl_env();
  fd_bank_t *  bank = fd_svm_mini_bank( env->mini, env->bank_idx );
  fd_txn_p_t txn[1];
  test_build_empty_txn( txn, bank, (fd_pubkey_t){ .ul = { 0xb1UL } }, (fd_pubkey_t){ .ul = { 0xb2UL } }, 0xb3UL, 0 );
  test_yucacl_run( env, txn, 1UL, 42U, 0 );

  fd_frag_meta_t const * meta = test_out_poh_meta( 0UL );
  FD_TEST( meta->sz==sizeof(fd_txn_p_t)+sizeof(fd_microblock_trailer_t) );
  FD_TEST( !test_yucacl_attached( env, 0UL ) );
  fd_yucacl_result_t const * res = test_yucacl_published( 0UL );
  FD_TEST( res && res->seq_id==42U && res->scheduler_gen==7 && res->txn_cnt==1 );
  FD_TEST( !res->execution_success );
  FD_TEST( res->transaction_err_cnt==1 );
  FD_TEST( res->transaction_err[ 0 ]==fd_yucacl_txn_err_from_runtime_err( env->execle->txn_out[ 0 ].err.txn_err ) );
  FD_TEST( res->transaction_err[ 0 ]!=yuca_types_TransactionErrorReason_COMMIT_CANCELLED );
  test_env_destroy( env );
}

FD_UNIT_TEST( yucacl_single_committed_failed ) {
  /* Committed, its instruction failed (fees only): committed, and
     reported failed */
  test_env_t * env  = test_yucacl_env();
  fd_bank_t *  bank = fd_svm_mini_bank( env->mini, env->bank_idx );
  test_yucacl_fee( bank );
  fd_pubkey_t payer = { .ul = { 0xc1UL } };
  fd_pubkey_t to    = { .ul = { 0xc2UL } };
  test_fund_account( env, &payer, 1000000UL );
  test_fund_account( env, &to,    10000000UL );
  fd_txn_p_t txn[1];
  test_build_system_transfer_txn( txn, bank, payer, to, 1000000000UL ); /* more than it has */
  test_yucacl_run( env, txn, 1UL, 43U, 0 );

  FD_TEST( env->execle->txn_out[ 0 ].err.txn_err==FD_RUNTIME_TXN_ERR_INSTRUCTION_ERROR );
  FD_TEST( !test_yucacl_published( 0UL ) );
  fd_yucacl_result_t const * res = test_yucacl_attached( env, 0UL );
  FD_TEST( res && res->seq_id==43U && res->execution_success && res->ord==1043U && res->queue_us==2043 );
  FD_TEST( res->not_ready_us==3043 && res->head_us==4043 );
  FD_TEST( res->transaction_err_cnt==1 && res->transaction_err[ 0 ]==yuca_types_TransactionErrorReason_INSTRUCTION_ERROR );
  FD_TEST( res->feepayer_balance[ 0 ]==1000000UL-5000UL );
  test_env_destroy( env );
}

FD_UNIT_TEST( yucacl_atomic_committed ) {
  /* An atomic batch commits whole: one result, on its last microblock */
  test_env_t * env  = test_yucacl_env();
  fd_bank_t *  bank = fd_svm_mini_bank( env->mini, env->bank_idx );
  test_yucacl_fee( bank );
  fd_pubkey_t payer = { .ul = { 0xd1UL } };
  fd_pubkey_t to0   = { .ul = { 0xd2UL } };
  fd_pubkey_t to1   = { .ul = { 0xd3UL } };
  test_fund_account( env, &payer, 1000000000UL );
  test_fund_account( env, &to0,   10000000UL   );
  test_fund_account( env, &to1,   10000000UL   );
  fd_txn_p_t txns[2];
  test_build_system_transfer_txn( &txns[0], bank, payer, to0, 100UL );
  test_build_system_transfer_txn( &txns[1], bank, payer, to1, 200UL );
  test_yucacl_run( env, txns, 2UL, 44U, 1 );

  FD_TEST( !test_yucacl_published( 0UL ) );
  FD_TEST( !test_yucacl_attached( env, 0UL ) );
  fd_yucacl_result_t const * res = test_yucacl_attached( env, 1UL );
  FD_TEST( res && res->seq_id==44U && res->txn_cnt==2 && res->execution_success && !res->transaction_err_cnt );
  FD_TEST( res->sanitize_success[ 0 ] && res->sanitize_success[ 1 ] );
  FD_TEST( res->consumed_cus[ 0 ]>0U && res->consumed_cus[ 1 ]>0U );
  /* The members share the fee payer's account: each reports its balance
     after the whole batch */
  FD_TEST( res->feepayer_balance[ 0 ]==1000000000UL-2UL*5000UL-300UL );
  FD_TEST( res->feepayer_balance[ 1 ]==1000000000UL-2UL*5000UL-300UL );
  FD_TEST( test_read_lamports( env, &payer )==res->feepayer_balance[ 1 ] );
  test_env_destroy( env );
}

FD_UNIT_TEST( yucacl_atomic_failed ) {
  /* An atomic batch whose second member fails: nothing commits, answered
     at once, the second's error, the first cancelled */
  test_env_t * env  = test_yucacl_env();
  fd_bank_t *  bank = fd_svm_mini_bank( env->mini, env->bank_idx );
  test_yucacl_fee( bank );
  fd_pubkey_t payer = { .ul = { 0xe1UL } };
  fd_pubkey_t to0   = { .ul = { 0xe2UL } };
  fd_pubkey_t to1   = { .ul = { 0xe3UL } };
  test_fund_account( env, &payer, 1000000UL );
  test_fund_account( env, &to0,   10000000UL );
  test_fund_account( env, &to1,   10000000UL );
  fd_txn_p_t txns[2];
  test_build_system_transfer_txn( &txns[0], bank, payer, to0, 100UL );
  test_build_system_transfer_txn( &txns[1], bank, payer, to1, 1000000000UL );
  test_yucacl_run( env, txns, 2UL, 45U, 1 );

  FD_TEST( !test_yucacl_attached( env, 0UL ) && !test_yucacl_attached( env, 1UL ) );
  fd_yucacl_result_t const * res = test_yucacl_published( 0UL );
  FD_TEST( res && res->seq_id==45U && res->txn_cnt==2 && !res->execution_success && res->ord==1045U && res->queue_us==2045 );
  FD_TEST( res->not_ready_us==3045 && res->head_us==4045 );
  FD_TEST( res->transaction_err_cnt==2 );
  FD_TEST( res->transaction_err[ 0 ]==yuca_types_TransactionErrorReason_COMMIT_CANCELLED );
  FD_TEST( res->transaction_err[ 1 ]==yuca_types_TransactionErrorReason_INSTRUCTION_ERROR );
  FD_TEST( res->consumed_cus[ 0 ]>0U ); /* it ran before the second failed */
  FD_TEST( !test_yucacl_published( 1UL ) );
  FD_TEST( test_read_lamports( env, &payer )==1000000UL );
  test_env_destroy( env );
}

FD_UNIT_TEST( yucacl_be_copy_already_processed ) {
  /* A Block Engine bundle pack kept while the builder built the block,
     scheduled after the builder landed the same transactions: the
     status cache refuses the landed one, the whole bundle fails, nothing
     of it commits (its fresh member neither), no result goes to the
     builder, no tip moves and the rebate carries no initializer result */
  for( int fresh_first=0; fresh_first<2; fresh_first++ ) {
    test_env_t * env  = test_yucacl_env();
    fd_bank_t *  bank = fd_svm_mini_bank( env->mini, env->bank_idx );
    test_yucacl_fee( bank );
    fd_pubkey_t payer  = { .ul = { 0x111UL } };
    fd_pubkey_t payer2 = { .ul = { 0x112UL } };
    fd_pubkey_t to0    = { .ul = { 0x121UL } };
    fd_pubkey_t to1    = { .ul = { 0x122UL } };
    test_fund_account( env, &payer,  1000000000UL );
    test_fund_account( env, &payer2, 1000000000UL );
    test_fund_account( env, &to0,    10000000UL   );
    test_fund_account( env, &to1,    10000000UL   );
    fd_txn_p_t landed[2];
    test_build_system_transfer_txn( &landed[0], bank, payer, to0, 100UL );
    test_build_system_transfer_txn( &landed[1], bank, payer, to1, 200UL );
    test_yucacl_run( env, landed, 2UL, 46U, 1 );
    fd_yucacl_result_t const * res = test_yucacl_attached( env, 1UL );
    FD_TEST( res && res->seq_id==46U && res->execution_success );
    ulong payer_bal  = test_read_lamports( env, &payer  );
    ulong payer2_bal = test_read_lamports( env, &payer2 );
    ulong to0_bal    = test_read_lamports( env, &to0    );
    ulong to1_bal    = test_read_lamports( env, &to1    );
    FD_TEST( payer_bal==1000000000UL-2UL*5000UL-300UL );

    ulong already0  = fd_metrics_tl[ MIDX( COUNTER, EXECLE, TXN_PROCESSED )+FD_METRICS_ENUM_TXN_RESULT_V_ALREADY_PROCESSED_IDX ];
    ulong unlanded0 = fd_metrics_tl[ MIDX( COUNTER, EXECLE, TXN_PROCESSED_BY_LANDING )+FD_METRICS_ENUM_TXN_LANDING_RESULT_V_DROPPED_IDX ];

    fd_txn_p_t copy[3];
    ulong      copy_cnt = 0UL;
    if( fresh_first ) test_build_system_transfer_txn( &copy[ copy_cnt++ ], bank, payer2, to0, 7UL );
    copy[ copy_cnt++ ] = landed[0];
    copy[ copy_cnt++ ] = landed[1];
    /* As pack schedules a Block Engine bundle.  test_stem publishes
       from seq 0 again. */
    for( ulong i=0UL; i<copy_cnt; i++ ) copy[ i ].source_tpu = FD_TXN_M_TPU_SOURCE_BUNDLE;
    test_execle_run( env, copy, copy_cnt, 9U, 40UL, 1 );
    ulong seq0 = 0UL;

    ulong landed_idx = (ulong)fresh_first; /* the first landed member */
    if( fresh_first ) FD_TEST( env->execle->txn_out[ 0 ].err.txn_err==FD_RUNTIME_EXECUTE_SUCCESS ); /* it ran */
    FD_TEST( env->execle->txn_out[ landed_idx ].err.txn_err==FD_RUNTIME_TXN_ERR_ALREADY_PROCESSED );
    for( ulong i=0UL; i<copy_cnt; i++ ) {
      FD_TEST( !env->execle->txn_out[ i ].err.is_committable );
      fd_frag_meta_t const * meta = test_out_poh_meta( seq0+i );
      FD_TEST( fd_frag_meta_seq_query( meta )==seq0+i );
      FD_TEST( meta->sz==sizeof(fd_txn_p_t)+sizeof(fd_microblock_trailer_t) ); /* no result rides it */
      fd_txn_p_t const * out_txn = fd_chunk_to_laddr( env->execle->out_poh->mem, meta->chunk );
      FD_TEST( !(out_txn->flags & FD_TXN_P_FLAGS_EXECUTE_SUCCESS) );
      FD_TEST( test_out_poh_trailer_bundle( env, seq0+i )->tips==0UL );
    }
    fd_txn_p_t const * out_landed = fd_chunk_to_laddr( env->execle->out_poh->mem, test_out_poh_meta( seq0+landed_idx )->chunk );
    FD_TEST( (out_landed->flags & FD_TXN_P_FLAGS_RESULT_MASK)==((uint)(-FD_RUNTIME_TXN_ERR_ALREADY_PROCESSED)<<24) );
    FD_TEST( !test_yucacl_published( 0UL ) );

    FD_TEST( test_read_lamports( env, &payer  )==payer_bal  );
    FD_TEST( test_read_lamports( env, &payer2 )==payer2_bal );
    FD_TEST( test_read_lamports( env, &to0    )==to0_bal    );
    FD_TEST( test_read_lamports( env, &to1    )==to1_bal    );
    FD_TEST( fd_metrics_tl[ MIDX( COUNTER, EXECLE, TXN_PROCESSED )+FD_METRICS_ENUM_TXN_RESULT_V_ALREADY_PROCESSED_IDX ]==already0+1UL );
    FD_TEST( fd_metrics_tl[ MIDX( COUNTER, EXECLE, TXN_PROCESSED_BY_LANDING )+FD_METRICS_ENUM_TXN_LANDING_RESULT_V_DROPPED_IDX ]==unlanded0+copy_cnt );

    test_execle_flush_rebate( env );
    fd_pack_rebate_t const * rebate = fd_chunk_to_laddr( env->execle->out_pack->mem, test_out_pack_meta( 0UL )->chunk );
    FD_TEST( fd_frag_meta_seq_query( test_out_pack_meta( 0UL ) )==0UL && rebate->ib_result==0 );
    test_env_destroy( env );
  }
}

FD_UNIT_TEST( yucacl_not_yuca ) {
  /* An ordinary transaction gets no result */
  test_env_t * env  = test_yucacl_env();
  fd_bank_t *  bank = fd_svm_mini_bank( env->mini, env->bank_idx );
  test_yucacl_fee( bank );
  fd_pubkey_t payer = { .ul = { 0xf1UL } };
  fd_pubkey_t to    = { .ul = { 0xf2UL } };
  test_fund_account( env, &payer, 1000000000UL );
  test_fund_account( env, &to,    10000000UL   );
  fd_txn_p_t txn[1];
  test_build_system_transfer_txn( txn, bank, payer, to, 1UL );
  test_execle_run( env, txn, 1UL, 0U, 0UL, 0 );
  FD_TEST( test_out_poh_meta( 0UL )->sz==sizeof(fd_txn_p_t)+sizeof(fd_microblock_trailer_t) );
  FD_TEST( !test_yucacl_published( 0UL ) );
  test_env_destroy( env );
}

FD_UNIT_TEST( yucacl_txn_err_map ) {
  /* Every error the runtime gives a transaction, by name */
# define MAP( rt, pb ) FD_TEST( fd_yucacl_txn_err_from_runtime_err( FD_RUNTIME_TXN_ERR_##rt )==yuca_types_TransactionErrorReason_##pb )
  MAP( ACCOUNT_LOADED_TWICE,                    ACCOUNT_LOADED_TWICE                    );
  MAP( ACCOUNT_NOT_FOUND,                       ACCOUNT_NOT_FOUND                       );
  MAP( PROGRAM_ACCOUNT_NOT_FOUND,               PROGRAM_ACCOUNT_NOT_FOUND               );
  MAP( INSUFFICIENT_FUNDS_FOR_FEE,              INSUFFICIENT_FUNDS_FOR_FEE              );
  MAP( INVALID_ACCOUNT_FOR_FEE,                 INVALID_ACCOUNT_FOR_FEE                 );
  MAP( ALREADY_PROCESSED,                       ALREADY_PROCESSED                       );
  MAP( BLOCKHASH_NOT_FOUND,                     BLOCKHASH_NOT_FOUND                     );
  MAP( INSTRUCTION_ERROR,                       INSTRUCTION_ERROR                       );
  MAP( SIGNATURE_FAILURE,                       SIGNATURE_FAILURE                       );
  MAP( INVALID_PROGRAM_FOR_EXECUTION,           INVALID_PROGRAM_FOR_EXECUTION           );
  MAP( SANITIZE_FAILURE,                        SANITIZE_FAILURE                        );
  MAP( WOULD_EXCEED_MAX_BLOCK_COST_LIMIT,       WOULD_EXCEED_MAX_BLOCK_COST_LIMIT       );
  MAP( UNSUPPORTED_VERSION,                     UNSUPPORTED_VERSION                     );
  MAP( WOULD_EXCEED_MAX_ACCOUNT_COST_LIMIT,     WOULD_EXCEED_MAX_ACCOUNT_COST_LIMIT     );
  MAP( WOULD_EXCEED_ACCOUNT_DATA_BLOCK_LIMIT,   WOULD_EXCEED_ACCOUNT_DATA_BLOCK_LIMIT   );
  MAP( TOO_MANY_ACCOUNT_LOCKS,                  TOO_MANY_ACCOUNT_LOCKS                  );
  MAP( ADDRESS_LOOKUP_TABLE_NOT_FOUND,          ADDRESS_LOOKUP_TABLE_NOT_FOUND          );
  MAP( INVALID_ADDRESS_LOOKUP_TABLE_OWNER,      INVALID_ADDRESS_LOOKUP_TABLE_OWNER      );
  MAP( INVALID_ADDRESS_LOOKUP_TABLE_DATA,       INVALID_ADDRESS_LOOKUP_TABLE_DATA       );
  MAP( INVALID_ADDRESS_LOOKUP_TABLE_INDEX,      INVALID_ADDRESS_LOOKUP_TABLE_INDEX      );
  MAP( WOULD_EXCEED_MAX_VOTE_COST_LIMIT,        WOULD_EXCEED_MAX_VOTE_COST_LIMIT        );
  MAP( WOULD_EXCEED_ACCOUNT_DATA_TOTAL_LIMIT,   WOULD_EXCEED_ACCOUNT_DATA_TOTAL_LIMIT   );
  MAP( DUPLICATE_INSTRUCTION,                   DUPLICATE_INSTRUCTION                   );
  MAP( INSUFFICIENT_FUNDS_FOR_RENT,             INSUFFICIENT_FUNDS_FOR_RENT             );
  MAP( MAX_LOADED_ACCOUNTS_DATA_SIZE_EXCEEDED,  MAX_LOADED_ACCOUNTS_DATA_SIZE_EXCEEDED  );
  MAP( INVALID_LOADED_ACCOUNTS_DATA_SIZE_LIMIT, INVALID_LOADED_ACCOUNTS_DATA_SIZE_LIMIT );
  MAP( UNBALANCED_TRANSACTION,                  UNBALANCED_TRANSACTION                  );
  MAP( BUNDLE_PEER,                             COMMIT_CANCELLED                        );
  MAP( BLOCKHASH_NONCE_ALREADY_ADVANCED,        BLOCKHASH_NOT_FOUND                     );
  MAP( BLOCKHASH_FAIL_ADVANCE_NONCE_INSTR,      BLOCKHASH_NOT_FOUND                     );
  MAP( BLOCKHASH_FAIL_WRONG_NONCE,              BLOCKHASH_NOT_FOUND                     );
# undef MAP
  FD_TEST( fd_yucacl_txn_err_from_runtime_err( FD_RUNTIME_EXECUTE_SUCCESS )==yuca_types_TransactionErrorReason_COMMIT_CANCELLED );
}

/* The path of a batch pack scheduled, end to end: execle (the tile as
   built), motor (the tile as built, test_execle_motor.c: the result a
   microblock carries, the executed_txn reports) and the yucacl tile's
   queue of the session the batch came from (fd_yucacl_results.c, which
   encodes the queued results).  Every way a batch ends here leaves
   exactly one result queued, of the kind it is owed: ran and failed
   apart from never ran. */

#include "../../disco/yucacl/fd_yucacl_results.c"
#include "test_execle_motor.h"

#define E2E_GEN ((ushort)7) /* test_yucacl_run's scheduler_gen */

static fd_yucacl_tile_t * e2e_tile;

/* e2e_env: a fresh execle, and a motor leading its bank's slot that
   reads its microblocks */

static test_env_t *
e2e_env( void ) {
  test_env_t * env = test_yucacl_env();
  fd_execle_out_t const * out = env->execle->out_poh;
  test_motor_new( mini->wksp, TOPO_TAG, out->mem, out->chunk0, out->wmark, fd_svm_mini_bank( env->mini, env->bank_idx )->f.slot );
  return env;
}

/* e2e_take: motor takes the microblocks execle published, in order
   (there must be mb_cnt), then the yucacl tile the results execle and
   motor published.  Returns how many results execle and motor
   published, the executed_txn reports in *landed (LANDED) and
   *unlanded (UNLANDED). */

static ulong
e2e_take( test_env_t * env,
          ulong        mb_cnt,
          ulong *      landed,
          ulong *      unlanded ) {
  (void)env;
  ulong mb = 0UL;
  for( ;; mb++ ) {
    fd_frag_meta_t const * meta = test_out_poh_meta( mb );
    if( fd_frag_meta_seq_query( meta )!=mb ) break;
    FD_TEST( !test_motor_frag( meta->sig, meta->chunk, meta->sz ) );
  }
  FD_TEST( mb==mb_cnt );

  *landed = *unlanded = 0UL;
  ulong kind;
  for( ulong seq=0UL; test_motor_executed( seq, &kind ); seq++ ) {
    if( kind==FD_YUCACL_EXECUTED_TXN_LANDED ) (*landed)++;
    else { FD_TEST( kind==FD_YUCACL_EXECUTED_TXN_UNLANDED ); (*unlanded)++; }
  }

  fd_yucacl_result_t const * res;
  ulong answers = 0UL;
  for( ulong seq=0UL; (res = test_yucacl_published( seq )); seq++, answers++ ) fd_yucacl_result_enqueue( e2e_tile, res );
  for( ulong seq=0UL; (res = test_motor_result    ( seq )); seq++, answers++ ) fd_yucacl_result_enqueue( e2e_tile, res );
  return answers;
}

/* e2e_queued returns the one result queued for batch seq_id, NULL if
   none (two fail the test) */

static fd_yucacl_result_t const *
e2e_queued( uint seq_id ) {
  fd_yucacl_session_t const * sess  = &e2e_tile->session[ 0 ];
  fd_yucacl_result_t const *  found = NULL;
  for( ulong i=0UL; i<sess->result_cnt; i++ ) {
    fd_yucacl_result_t const * q = &sess->result[ (sess->result_head+i) % FD_YUCACL_RESULT_MAX ];
    if( q->seq_id!=seq_id ) continue;
    FD_TEST( !found );
    found = q;
  }
  return found;
}

/* e2e_not_committed checks the one result of seq_id is NotCommitted with
   a TransactionError of member idx for reason, and returns it */

static fd_yucacl_result_t const *
e2e_not_committed( uint  seq_id,
                   uint  idx,
                   uchar reason ) {
  fd_yucacl_result_t const * res = e2e_queued( seq_id );
  FD_TEST( res && !res->execution_success );
  uint nc_index, nc_reason;
  FD_TEST( fd_yucacl_result_kind( res, &nc_index, &nc_reason )==FD_METRICS_ENUM_YUCACL_RESULT_V_TRANSACTION_ERROR_IDX );
  FD_TEST( nc_index==idx && nc_reason==reason );
  return res;
}

/* e2e_raw runs a microblock as pack hands it to execle, member i
   Yuca if bit i of yuca_mask, with the metadata given */

static void
e2e_raw( test_env_t * env,
         fd_txn_p_t * txns,
         ulong        txn_cnt,
         ulong        yuca_mask,
         uchar        revert_on_error,
         int          is_bundle,
         uint         seq_id ) {
  fd_bank_t * bank = fd_svm_mini_bank( env->mini, env->bank_idx );
  fd_txn_e_t * in_txn = fd_chunk_to_laddr( env->execle->pack_in_mem, env->execle->pack_in_chunk0 );
  for( ulong i=0UL; i<txn_cnt; i++ ) {
    fd_memset( &in_txn[ i ], 0, sizeof(fd_txn_e_t) );
    fd_memcpy( in_txn[ i ].txnp, &txns[ i ], sizeof(fd_txn_p_t) );
    if( is_bundle ) in_txn[ i ].txnp->flags |= FD_TXN_P_FLAGS_BUNDLE;
    if( !(yuca_mask & (1UL<<i)) ) continue;
    in_txn[ i ].txnp->source_tpu = FD_TXN_M_TPU_SOURCE_YUCA;
    in_txn[ i ].yucacl = (fd_txn_yucacl_t){ .seq_id = seq_id, .scheduler_gen = E2E_GEN, .batch_idx = (uchar)i, .revert_on_error = revert_on_error };
  }
  *(fd_microblock_execle_trailer_t *)( in_txn+txn_cnt ) = (fd_microblock_execle_trailer_t){ .bank_idx = env->bank_idx, .is_bundle = is_bundle };
  ulong sig = fd_disco_poh_sig( bank->f.slot, POH_PKT_TYPE_MICROBLOCK, env->execle->kind_id );
  ulong sz  = txn_cnt*sizeof(fd_txn_e_t) + sizeof(fd_microblock_execle_trailer_t);
  ulong seq = env->in_seq++;
  FD_TEST( !before_frag( env->execle, 0UL, seq, sig ) );
  during_frag( env->execle, 0UL, seq, sig, env->execle->pack_in_chunk0, sz, 0UL );
  fd_stem_context_t stem[1];
  after_frag( env->execle, 0UL, seq, sig, sz, 0UL, (ulong)fd_frag_meta_ts_comp( fd_tickcount() ), test_yucacl_stem( env->execle, stem ) );
}

/* e2e_funded: a fresh execle whose fee payer and recipients are funded
   (the payer with payer_lamports) */

static test_env_t *
e2e_funded( fd_pubkey_t const * payer,
            ulong               payer_lamports,
            fd_pubkey_t const * to,
            ulong               to_cnt ) {
  test_env_t * env = e2e_env();
  test_yucacl_fee( fd_svm_mini_bank( env->mini, env->bank_idx ) );
  if( payer_lamports ) test_fund_account( env, payer, payer_lamports );
  for( ulong i=0UL; i<to_cnt; i++ ) test_fund_account( env, &to[ i ], 10000000UL );
  return env;
}

FD_UNIT_TEST( yucacl_end_to_end ) {
  e2e_tile = aligned_alloc( alignof(fd_yucacl_tile_t), fd_ulong_align_up( sizeof(fd_yucacl_tile_t), alignof(fd_yucacl_tile_t) ) );
  FD_TEST( e2e_tile );
  fd_memset( e2e_tile, 0, sizeof(fd_yucacl_tile_t) );
  e2e_tile->session_cnt                = 1UL;
  e2e_tile->session[ 0 ].tile          = e2e_tile;
  e2e_tile->session[ 0 ].scheduler_gen = E2E_GEN;

  fd_pubkey_t payer = { .ul = { 0x5a1UL } };
  fd_pubkey_t to[3] = { { .ul = { 0x5b1UL } }, { .ul = { 0x5b2UL } }, { .ul = { 0x5b3UL } } };
  fd_txn_p_t  txns[3];
  test_env_t * env;
  fd_bank_t *  bank;
  ulong        landed, unlanded;
  fd_yucacl_result_t const * res;

  /* 101: one transaction, committed: Committed, from motor */
  env = e2e_funded( &payer, 1000000000UL, to, 1UL ); bank = fd_svm_mini_bank( env->mini, env->bank_idx );
  test_build_system_transfer_txn( &txns[0], bank, payer, to[0], 1000UL );
  test_yucacl_run( env, txns, 1UL, 101U, 0 );
  FD_TEST( e2e_take( env, 1UL, &landed, &unlanded )==1UL ); /* answered once */
  FD_TEST( landed==1UL && !unlanded );
  res = e2e_queued( 101U );
  FD_TEST( res && res->execution_success && res->txn_cnt==1U && res->sanitize_success[ 0 ] && !res->transaction_err[ 0 ] );
  test_env_destroy( env );

  /* 102: committed, its instruction failed (fees only): Committed, the
     transaction reported failed (ran and failed) */
  env = e2e_funded( &payer, 1000000UL, to, 1UL ); bank = fd_svm_mini_bank( env->mini, env->bank_idx );
  test_build_system_transfer_txn( &txns[0], bank, payer, to[0], 1000000000UL );
  test_yucacl_run( env, txns, 1UL, 102U, 0 );
  FD_TEST( e2e_take( env, 1UL, &landed, &unlanded )==1UL ); /* answered once */
  FD_TEST( landed==1UL && !unlanded );
  res = e2e_queued( 102U );
  FD_TEST( res && res->execution_success && res->transaction_err[ 0 ]==yuca_types_TransactionErrorReason_INSTRUCTION_ERROR );
  FD_TEST( res->consumed_cus[ 0 ] && res->feepayer_balance[ 0 ]==1000000UL-5000UL );
  test_env_destroy( env );

  /* 103: not committable (its fee payer does not exist): NotCommitted
     with the transaction's error, from execle */
  env = e2e_funded( &payer, 0UL, to, 1UL ); bank = fd_svm_mini_bank( env->mini, env->bank_idx );
  test_build_system_transfer_txn( &txns[0], bank, payer, to[0], 1UL );
  test_yucacl_run( env, txns, 1UL, 103U, 0 );
  int err103 = env->execle->txn_out[ 0 ].err.txn_err;
  FD_TEST( err103 );
  FD_TEST( e2e_take( env, 1UL, &landed, &unlanded )==1UL ); /* answered once */
  FD_TEST( !landed && unlanded==1UL );
  e2e_not_committed( 103U, 0U, (uchar)fd_yucacl_txn_err_from_runtime_err( err103 ) );
  test_env_destroy( env );

  /* 104: atomic, all three commit: Committed, from motor on the last
     member's microblock */
  env = e2e_funded( &payer, 1000000000UL, to, 3UL ); bank = fd_svm_mini_bank( env->mini, env->bank_idx );
  for( ulong i=0UL; i<3UL; i++ ) test_build_system_transfer_txn( &txns[i], bank, payer, to[i], 100UL+i );
  test_yucacl_run( env, txns, 3UL, 104U, 1 );
  FD_TEST( e2e_take( env, 3UL, &landed, &unlanded )==1UL ); /* answered once */
  FD_TEST( landed==3UL && !unlanded );
  res = e2e_queued( 104U );
  FD_TEST( res && res->execution_success && res->txn_cnt==3U && !res->transaction_err_cnt );
  for( ulong i=0UL; i<3UL; i++ ) FD_TEST( res->sanitize_success[ i ] && res->consumed_cus[ i ] );
  test_env_destroy( env );

  /* 105: atomic, the second member fails: nothing commits; NotCommitted
     at the second, from execle */
  env = e2e_funded( &payer, 1000000UL, to, 3UL ); bank = fd_svm_mini_bank( env->mini, env->bank_idx );
  test_build_system_transfer_txn( &txns[0], bank, payer, to[0], 100UL );
  test_build_system_transfer_txn( &txns[1], bank, payer, to[1], 1000000000UL );
  test_build_system_transfer_txn( &txns[2], bank, payer, to[2], 100UL );
  test_yucacl_run( env, txns, 3UL, 105U, 1 );
  FD_TEST( e2e_take( env, 3UL, &landed, &unlanded )==1UL ); /* answered once */
  FD_TEST( !landed && unlanded==3UL );
  res = e2e_not_committed( 105U, 1U, yuca_types_TransactionErrorReason_INSTRUCTION_ERROR );
  FD_TEST( res->consumed_cus[ 0 ] && res->consumed_cus[ 1 ] && !res->consumed_cus[ 2 ] ); /* the third never ran */
  FD_TEST( test_read_lamports( env, &payer )==1000000UL );
  test_env_destroy( env );

  /* 106: atomic, the first member is not committable: the others never
     run */
  env = e2e_funded( &payer, 0UL, to, 3UL ); bank = fd_svm_mini_bank( env->mini, env->bank_idx );
  for( ulong i=0UL; i<3UL; i++ ) test_build_system_transfer_txn( &txns[i], bank, payer, to[i], 100UL+i );
  test_yucacl_run( env, txns, 3UL, 106U, 1 );
  int err106 = env->execle->txn_out[ 0 ].err.txn_err;
  FD_TEST( err106 );
  FD_TEST( e2e_take( env, 3UL, &landed, &unlanded )==1UL ); /* answered once */
  FD_TEST( !landed && unlanded==3UL );
  res = e2e_not_committed( 106U, 0U, (uchar)fd_yucacl_txn_err_from_runtime_err( err106 ) );
  FD_TEST( !res->consumed_cus[ 1 ] && !res->consumed_cus[ 2 ] );
  test_env_destroy( env );

  /* 107: atomic, the second member's accounts do not lock (one account
     twice): the batch's accounts are never acquired, nothing runs */
  env = e2e_funded( &payer, 1000000000UL, to, 1UL ); bank = fd_svm_mini_bank( env->mini, env->bank_idx );
  test_build_system_transfer_txn( &txns[0], bank, payer, to[0], 100UL );
  test_build_empty_txn( &txns[1], bank, payer, payer, 0x107UL, 0 );
  test_yucacl_run( env, txns, 2UL, 107U, 1 );
  FD_TEST( e2e_take( env, 2UL, &landed, &unlanded )==1UL ); /* answered once */
  FD_TEST( !landed && unlanded==2UL );
  res = e2e_not_committed( 107U, 1U, yuca_types_TransactionErrorReason_ACCOUNT_LOADED_TWICE );
  FD_TEST( !res->consumed_cus[ 0 ] && !res->consumed_cus[ 1 ] );
  test_env_destroy( env );

  /* The validator's own transaction: landed, not reported, no result */
  ulong queued = e2e_tile->session[ 0 ].result_cnt;
  env = e2e_funded( &payer, 1000000000UL, to, 1UL ); bank = fd_svm_mini_bank( env->mini, env->bank_idx );
  test_build_system_transfer_txn( &txns[0], bank, payer, to[0], 1UL );
  e2e_raw( env, txns, 1UL, 0UL, 0, 0, 0U );
  FD_TEST( e2e_take( env, 1UL, &landed, &unlanded )==0UL ); /* answered never */
  FD_TEST( !landed && !unlanded && e2e_tile->session[ 0 ].result_cnt==queued );
  test_env_destroy( env );

  /* What pack never hands execle (a batch beside another transaction in
     one microblock, metadata that contradicts the microblock) executes
     without a crash and answers nothing that is not owed */
  env = e2e_funded( &payer, 1000000000UL, to, 2UL ); bank = fd_svm_mini_bank( env->mini, env->bank_idx );
  test_build_system_transfer_txn( &txns[0], bank, payer, to[0], 1UL );
  test_build_system_transfer_txn( &txns[1], bank, payer, to[1], 2UL );
  e2e_raw( env, txns, 2UL, 1UL, 0, 0, 108U );         /* a Yuca transaction and the validator's own */
  FD_TEST( e2e_take( env, 1UL, &landed, &unlanded )==0UL ); /* answered never */
  FD_TEST( landed==1UL && !unlanded );                /* only the Yuca one reported */
  test_env_destroy( env );
  env = e2e_funded( &payer, 1000000000UL, to, 2UL ); bank = fd_svm_mini_bank( env->mini, env->bank_idx );
  test_build_system_transfer_txn( &txns[0], bank, payer, to[0], 1UL );
  test_build_system_transfer_txn( &txns[1], bank, payer, to[1], 2UL );
  e2e_raw( env, txns, 2UL, 3UL, 0, 1, 109U );         /* a bundle not atomic */
  FD_TEST( e2e_take( env, 2UL, &landed, &unlanded )==0UL ); /* answered never */
  FD_TEST( landed==2UL && !unlanded );
  test_env_destroy( env );
  env = e2e_funded( &payer, 1000000000UL, to, 1UL ); bank = fd_svm_mini_bank( env->mini, env->bank_idx );
  test_build_system_transfer_txn( &txns[0], bank, payer, to[0], 1UL );
  e2e_raw( env, txns, 1UL, 1UL, 1, 0, 110U );         /* an atomic batch outside a bundle */
  FD_TEST( e2e_take( env, 1UL, &landed, &unlanded )==0UL ); /* answered never */
  FD_TEST( landed==1UL && !unlanded );
  test_env_destroy( env );
  FD_TEST( !e2e_queued( 108U ) && !e2e_queued( 109U ) && !e2e_queued( 110U ) );

  /* Seven batches, seven results, none twice, none dropped */
  FD_TEST( e2e_tile->session[ 0 ].result_cnt==7UL );
  for( uint s=101U; s<=107U; s++ ) FD_TEST( e2e_queued( s ) );
  ulong const * dropped = e2e_tile->metrics.result_dropped;
  FD_TEST( !dropped[ FD_METRICS_ENUM_YUCACL_RESULT_DROP_V_STALE_IDX ] && !dropped[ FD_METRICS_ENUM_YUCACL_RESULT_DROP_V_QUEUE_FULL_IDX ] );

  /* A result taken twice stays one; one of a session no longer there
     (set-identity gave it a new generation) is dropped, counted */
  fd_yucacl_result_t again = *e2e_queued( 104U );
  fd_yucacl_result_enqueue( e2e_tile, &again );
  FD_TEST( e2e_tile->session[ 0 ].result_cnt==7UL );
  again.scheduler_gen = (ushort)( E2E_GEN+1 );
  fd_yucacl_result_enqueue( e2e_tile, &again );
  FD_TEST( e2e_tile->session[ 0 ].result_cnt==7UL && dropped[ FD_METRICS_ENUM_YUCACL_RESULT_DROP_V_STALE_IDX ]==1UL );

  free( e2e_tile );
}

int
main( int     argc,
      char ** argv ) {
  fd_svm_mini_limits_t limits[1];
  fd_svm_mini_limits_default( limits );
  limits->max_live_slots      = MAX_LIVE_SLOTS;
  limits->max_txn_per_slot    = MAX_TXN_PER_SLOT;
  limits->max_txn_write_locks = MAX_TX_ACCOUNT_LOCKS;
  limits->wksp_addl_sz        = 1UL<<30; /* lazily paged */
  limits->accdb_joiner_cnt    = 2UL;
  mini = fd_svm_test_boot( &argc, &argv, limits );
  fd_metrics_register( (ulong *)fd_metrics_new( metrics_scratch, 0UL ) );

  /* Only the tests of this file */
  char * filter[3] = { argv[ 0 ], "yucacl_", NULL }; /* fd_unit_tests writes argv[ argc ] */
  fd_unit_tests( 2, filter );

  FD_LOG_NOTICE(( "pass" ));
  fd_svm_test_halt( mini );
  return 0;
}
