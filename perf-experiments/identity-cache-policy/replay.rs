#![allow(dead_code)]
#[path = "tx_types.rs"] mod tx;
#[path = "types.rs"] mod blockchaintest;
use alloy_consensus::{TxReceipt,SignableTransaction,EthereumTypedTransaction,EthereumTxEnvelope,TxEip4844,transaction::Recovered,proofs::calculate_receipt_root};
use alloy_primitives::{Address,Bytes,U256,B256,map::AddressSet};
use evm2::{BaseEvmTypes,Evm,SpecId,Precompiles,ethereum::{RecoveredTxEnvelope,ethereum_tx_registry},env::BlockEnv,
 evm::{InMemoryDB,AccountInfo,precompile::{PrecompileProvider,PrecompileOutput},PrewarmSet},
 interpreter::{Message,GasTracker},PrecompileError,
 block::{BlockExecutor,BundleSource,bundle_state::BundleRetention,ethereum::{EthBlockExecutor,EthBlockExecutionCtx,EthBlockRules,EthReceiptBuilder}}};
use reth_evm::precompile_cache::{CachedPrecompileProvider,PrecompileCacheMap,PrecompileCachePolicy};
use std::{sync::{Arc,Mutex},collections::BTreeMap,borrow::Cow,time::Instant,hint::black_box};
use blockchaintest::{BlockchainTest,BlockchainTestCase,BlockHeader};

type Counts=Arc<Mutex<BTreeMap<String,(u64,u64,u64)>>>;
struct Provider { inner: CachedPrecompileProvider<BaseEvmTypes,SpecId>, counts: Option<Counts> }
impl PrecompileProvider<BaseEvmTypes> for Provider {
 fn addresses(&self)->Vec<Address>{self.inner.addresses()}
 fn contains(&self,a:&Address)->bool{self.inner.contains(a)}
 fn precompile_ids(&self)->Vec<(Address,evm2::precompiles::PrecompileId)>{self.inner.precompile_ids()}
 fn move_precompiles(&mut self,moves:&[(Address,Address)])->Result<(),evm2::precompiles::MovePrecompileError>{self.inner.move_precompiles(moves)}
 fn warm_addresses(&self,w:&mut PrewarmSet){self.inner.warm_addresses(w)}
 fn execute(&mut self,e:&mut Evm<'_,BaseEvmTypes>,m:&Message<BaseEvmTypes>,g:&mut GasTracker)->Option<Result<PrecompileOutput,PrecompileError>>{
  let result=self.inner.execute(e,m,g);
  if let Some(c)=&self.counts {let mut lock=c.lock().unwrap();let count=lock.entry(format!("{}",m.call_target)).or_default();count.0+=1;count.1+=m.input.len() as u64;count.2+=g.spent();}
  result
 }
}
struct PreparedBlock { header: BlockHeader, txs: Vec<(RecoveredTxEnvelope,EthereumTxEnvelope<TxEip4844>)>, withdrawals:Vec<alloy_eips::eip4895::Withdrawal> }
fn prepare(case:&BlockchainTestCase)->(InMemoryDB,Vec<PreparedBlock>,SpecId) {
 let spec=SpecId::OSAKA;
 let mut db=InMemoryDB::default();
 for (a,acc) in &case.pre.0 {
  db.insert_account_info(a,AccountInfo::default().with_balance(acc.balance).with_nonce(acc.nonce.try_into().unwrap()).with_code(evm2::bytecode::Bytecode::from_stored(acc.code.clone())));
  for (k,v) in &acc.storage {db.insert_account_storage(a,k,v);}
 }
 for b in &case.block_hashes {db.insert_block_hash(&b.number,&b.hash);}
 db.insert_block_hash(&case.genesis_block_header.number,&case.genesis_block_header.hash);
 let blocks=case.blocks.iter().map(|b|{
  assert!(b.expect_exception.is_none());
  let raw=b.transactions.as_ref().unwrap_or_else(||&b.rlp_decoded.as_ref().unwrap().transactions);
  let txs=raw.iter().map(|r|{
   let kind=r.tx_type();
   let legacy_chain=if kind==0 && r.v>=U256::from(35){Some((r.v-U256::from(35))/U256::from(2))}else{None};
   let parity=if kind==0 {if r.v>=U256::from(35){(r.v-U256::from(35)).bit(0)}else{r.v==U256::from(28)}}else{r.v==U256::ONE};
   let signature=alloy_primitives::Signature::new(r.r,r.s,parity);
   let mut value=serde_json::to_value(r).unwrap();
   let fields=value.as_object_mut().unwrap();
   fields.insert("input".into(),serde_json::to_value(&r.data).unwrap());
   if kind==0 {fields.insert("chainId".into(),serde_json::to_value(legacy_chain).unwrap());}
   if kind!=0 && r.access_list.is_none(){fields.insert("accessList".into(),serde_json::json!([]));}
   let typed:EthereumTypedTransaction<TxEip4844>=serde_json::from_value(value).unwrap();
   let sender=alloy_consensus::crypto::secp256k1::recover_signer(&signature,typed.signature_hash()).unwrap();
   if let Some(expected)=r.sender {assert_eq!(sender,expected);}
   let signed:EthereumTxEnvelope<TxEip4844>=typed.clone().into_signed(signature).into();
   if let Some(hash)=r.hash {assert_eq!(*signed.tx_hash(),hash);}
   let env=match typed {
    EthereumTypedTransaction::Legacy(t)=>evm2::ethereum::TxEnvelope::Legacy(t),
    EthereumTypedTransaction::Eip2930(t)=>evm2::ethereum::TxEnvelope::Eip2930(t),
    EthereumTypedTransaction::Eip1559(t)=>evm2::ethereum::TxEnvelope::Eip1559(t),
    EthereumTypedTransaction::Eip4844(t)=>evm2::ethereum::TxEnvelope::Eip4844(t.into()),
    EthereumTypedTransaction::Eip7702(t)=>evm2::ethereum::TxEnvelope::Eip7702(evm2::ethereum::LazyTxEip7702::from_recovered_authorizations(t)),
    other=>panic!("unexpected fixture transaction: {other:?}")
   };
   let tx=Recovered::new_unchecked(env,sender);
   (tx,signed)
  }).collect();
  let withdrawals=b.withdrawals.as_ref().unwrap_or_else(||&b.rlp_decoded.as_ref().unwrap().withdrawals).iter().map(|w|alloy_eips::eip4895::Withdrawal{index:w.index.try_into().unwrap(),validator_index:w.validator_index.try_into().unwrap(),address:w.address,amount:w.amount.try_into().unwrap()}).collect();
  PreparedBlock{header:b.block_header.as_ref().or_else(||b.rlp_decoded.as_ref().and_then(|b|b.block_header.as_ref())).unwrap().clone(),txs,withdrawals}
 }).collect();
 (db,blocks,spec)
}
fn replay(mut db:InMemoryDB,blocks:&[PreparedBlock],spec:SpecId,cache:PrecompileCacheMap<SpecId>,policy:PrecompileCachePolicy,counts:Option<Counts>,verify:bool)->InMemoryDB {
 for b in blocks {
  let h=&b.header;
  let params=alloy_eips::eip7840::BlobParams::bpo2();
  let env=BlockEnv::<BaseEvmTypes>{number:h.number,beneficiary:h.coinbase,timestamp:h.timestamp,gas_limit:h.gas_limit,basefee:h.base_fee_per_gas.unwrap_or_default(),difficulty:U256::ZERO,prevrandao:U256::from_be_bytes(h.mix_hash.0),blob_basefee:U256::from(params.calc_blob_fee(h.excess_blob_gas.unwrap_or_default().try_into().unwrap())),..Default::default()};
  let provider=Provider{inner:CachedPrecompileProvider::new(Precompiles::base(spec),cache.clone(),spec,policy.clone(),true),counts:counts.clone()};
  let evm=Evm::<BaseEvmTypes>::new(spec,env,ethereum_tx_registry(spec),db,provider);
  let ctx=EthBlockExecutionCtx{tx_count_hint:Some(b.txs.len()),parent_hash:h.parent_hash,parent_beacon_block_root:h.parent_beacon_block_root,withdrawals:Some(Cow::Owned(b.withdrawals.clone())),..Default::default()};
  let mut executor=EthBlockExecutor::new(evm,ctx,EthBlockRules::default(),EthReceiptBuilder::default());
  executor.apply_pre_execution_changes().unwrap();
  for (env,tx) in &b.txs {executor.execute_transaction((env.clone(),tx)).unwrap();}
  let result=executor.apply_post_execution_changes(0).unwrap();
  assert_eq!(result.gas_used,u64::try_from(h.gas_used).unwrap());
  if verify {
   assert_eq!(calculate_receipt_root(&executor.receipts),h.receipt_trie);
   let bloom=executor.receipts.iter().fold(alloy_primitives::Bloom::ZERO,|b,r|b|r.bloom());
   assert_eq!(bloom,alloy_primitives::Bloom::from_slice(&h.bloom));
  }
  let mut evm=executor.evm;
  db=std::mem::take(evm.database_as_mut::<InMemoryDB>().unwrap());
  let bundle=executor.block_state.into_bundle_with_retention(BundleRetention::PlainState);
  db.commit_source(&BundleSource(&bundle));
  db.insert_block_hash(&h.number,&h.hash);
 }
 db
}
#[repr(C)]
struct Timespec { sec:i64, nsec:i64 }
unsafe extern "C" { fn clock_gettime(clock:i32, time:*mut Timespec)->i32; }
fn thread_ns()->u128 {
 let mut t=Timespec{sec:0,nsec:0};
 assert_eq!(unsafe{clock_gettime(3,&mut t)},0);
 t.sec as u128*1_000_000_000+t.nsec as u128
}
fn main(){
 let args=std::env::args().collect::<Vec<_>>();
 let mode=args.get(1).map(String::as_str).unwrap_or("profile");
 let suite:BlockchainTest=serde_json::from_slice(&std::fs::read("/mnt/d/reth-oss/work/precompile-policy/mainnet.json").unwrap()).unwrap();
 let (_,case)=suite.0.first_key_value().unwrap();
 let (db,blocks,spec)=prepare(case);
 assert!(matches!(case.network,blockchaintest::ForkSpec::BPO2));
 let policy=if args.get(2).is_some_and(|s|s=="skip-identity"){
  PrecompileCachePolicy::Addresses(Arc::new(Precompiles::<BaseEvmTypes>::base(spec).addresses().into_iter().filter(|a|*a!=Address::with_last_byte(4)).collect::<AddressSet>()))
 } else {PrecompileCachePolicy::All};
 let cache=PrecompileCacheMap::default();
 let counts=Arc::new(Mutex::new(BTreeMap::new()));
 let result=replay(db.clone(),&blocks,spec,cache.clone(),policy.clone(),Some(counts.clone()),true);
 let opposite=match &policy {
  PrecompileCachePolicy::All=>PrecompileCachePolicy::Addresses(Arc::new(Precompiles::<BaseEvmTypes>::base(spec).addresses().into_iter().filter(|a|*a!=Address::with_last_byte(4)).collect::<AddressSet>())),
  _=>PrecompileCachePolicy::All,
 };
 let other=replay(db.clone(),&blocks,spec,PrecompileCacheMap::default(),opposite,None,true);
 assert_eq!(result.cache,other.cache,"complete final state");
 println!("final_state_parity=true accounts={} storage_accounts={}",result.cache.accounts.len(),result.cache.storage.len());
 println!("sanity blocks={} txs={} network={:?} expected_accounts={}",blocks.len(),blocks.iter().map(|b|b.txs.len()).sum::<usize>(),case.network,case.post_state.as_ref().map_or(0,|p|p.len()));
 println!("counts={}",serde_json::to_string(&*counts.lock().unwrap()).unwrap());
 if mode=="profile"{return;}
 if mode.starts_with("paired-") {
  let baseline=PrecompileCachePolicy::All;
  let candidate=if mode=="paired-placebo" {baseline.clone()}else{PrecompileCachePolicy::Addresses(Arc::new(Precompiles::<BaseEvmTypes>::base(spec).addresses().into_iter().filter(|a|*a!=Address::with_last_byte(4)).collect::<AddressSet>()))};
  let warm_caches=[PrecompileCacheMap::default(),PrecompileCacheMap::default()];
  let policies=[baseline,candidate];
  for i in 0..2 {black_box(replay(db.clone(),&blocks,spec,warm_caches[i].clone(),policies[i].clone(),None,false));}
  let samples=if mode=="paired-placebo"{40}else{100};
  for pair in 0..samples {
   let order=if pair%2==0{[0,1]}else{[1,0]};
   for i in order {
    let mut input=db.clone();
    let current_cache=if mode=="paired-warm"{warm_caches[i].clone()}else{PrecompileCacheMap::default()};
    let timed_blocks=if mode=="paired-warm"{&blocks[..]}else{input=replay(input,&blocks[..1],spec,current_cache.clone(),policies[i].clone(),None,false);&blocks[1..]};
    let wall=Instant::now();let cpu=thread_ns();
    let output=replay(input,timed_blocks,spec,current_cache.clone(),policies[i].clone(),None,false);
    let cpu=thread_ns()-cpu;let wall=wall.elapsed().as_nanos();
    black_box(&output);println!("paired,{pair},{i},{wall},{cpu}");
   }
  }
  return;
 }

 for sample in 0..30 {
  let mut input=db.clone();
  let current_cache=if mode=="cold" || mode=="chronological"{PrecompileCacheMap::default()}else{cache.clone()};
  let timed_blocks=if mode=="chronological" {input=replay(input,&blocks[..1],spec,current_cache.clone(),policy.clone(),None,false); &blocks[1..]}else{&blocks[..]};
  let start=Instant::now();
  let output=replay(input,timed_blocks,spec,current_cache.clone(),policy.clone(),None,false);
  let ns=start.elapsed().as_nanos();
  black_box(&output); println!("sample,{sample},{ns}");
 }
}
