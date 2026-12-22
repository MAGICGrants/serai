#![cfg_attr(docsrs, feature(doc_cfg))]
#![doc = include_str!("../README.md")]
#![deny(missing_docs)]

use core::{marker::PhantomData, future::Future};
use std::collections::HashMap;

use group::GroupEncoding as _;

use serai_primitives::{coin::ExternalCoin, balance::Amount};

use serai_db::Transaction as DbTxn;

use primitives::{OutputType, ReceivedOutput as _, Payment};
use scanner::{
  LifetimeStage, ScannerFeed, KeyFor, AddressFor, OutputFor, EventualityFor, BlockFor,
  SchedulerUpdate, KeyScopedEventualities, Scheduler as SchedulerTrait,
};
use scheduler_primitives::*;
use utxo_scheduler_primitives::*;

mod db;
use db::Db;

/// The outputs which will be effected by a PlannedTransaction and received by Serai.
pub struct EffectedReceivedOutputs<S: ScannerFeed>(pub Vec<OutputFor<S>>);

/// A scheduler of transactions for networks premised on the UTXO model which support
/// transaction chaining.
#[expect(non_snake_case)]
#[derive(Clone)]
pub struct Scheduler<S: ScannerFeed, P: TransactionPlanner<S, EffectedReceivedOutputs<S>>> {
  planner: P,
  _S: PhantomData<S>,
}

impl<S: ScannerFeed, P: TransactionPlanner<S, EffectedReceivedOutputs<S>>> Scheduler<S, P> {
  /// Create a new scheduler.
  pub fn new(planner: P) -> Self {
    Self { planner, _S: PhantomData }
  }

  fn accumulate_outputs(txn: &mut impl DbTxn, outputs: Vec<OutputFor<S>>, from_scanner: bool) {
    let mut outputs_by_key = HashMap::new();
    for output in outputs {
      if !from_scanner {
        // Since this isn't being reported by the scanner, flag it so when the scanner does report
        // it, we don't accumulate it again
        Db::<S>::set_already_accumulated_output(txn, &output.id());
      } else if Db::<S>::take_if_already_accumulated_output(txn, &output.id()) {
        continue;
      }

      let coin = output.balance().coin;
      outputs_by_key
        // Index by key and coin
        .entry((output.key().to_bytes().as_ref().to_vec(), coin))
        // If we haven't accumulated here prior, read the outputs from the database
        .or_insert_with(|| (output.key(), Db::<S>::outputs(txn, output.key(), coin).unwrap()))
        .1
        .push(output);
    }
    // Write the outputs back to the database
    for ((_key_vec, coin), (key, outputs)) in outputs_by_key {
      Db::<S>::set_outputs(txn, key, coin, &outputs);
    }
  }

  async fn aggregate_inputs(
    &self,
    txn: &mut (impl Send + DbTxn),
    block: &BlockFor<S>,
    key_for_change: KeyFor<S>,
    key: KeyFor<S>,
    coin: ExternalCoin,
  ) -> Result<Vec<EventualityFor<S>>, <Self as SchedulerTrait<S>>::EphemeralError> {
    let mut eventualities = vec![];

    let mut operating_costs = Db::<S>::operating_costs(txn, coin).0;
    let mut outputs = Db::<S>::outputs(txn, key, coin).unwrap();
    while outputs.len() > P::MAX_INPUTS {
      let to_aggregate = outputs.drain(.. P::MAX_INPUTS).collect::<Vec<_>>();
      Db::<S>::set_outputs(txn, key, coin, &outputs);

      let Some(planned) = self
        .planner
        .plan_transaction_with_fee_amortization(
          &mut operating_costs,
          block,
          to_aggregate,
          vec![],
          Some(key_for_change),
        )
        .await?
      else {
        continue;
      };

      TransactionsToSign::<P::SignableTransaction>::send(txn, &key, &planned.signable);
      eventualities.push(planned.eventuality);
      Self::accumulate_outputs(txn, planned.auxilliary.0, false);

      // Reload the outputs for the next loop iteration
      outputs = Db::<S>::outputs(txn, key, coin).unwrap();
    }

    Db::<S>::set_operating_costs(txn, coin, Amount(operating_costs));
    Ok(eventualities)
  }

  fn fulfillable_payments(
    txn: &mut impl DbTxn,
    operating_costs: &mut u64,
    key: KeyFor<S>,
    coin: ExternalCoin,
    value_of_outputs: u64,
  ) -> Vec<Payment<AddressFor<S>>> {
    // Fetch all payments for this key
    let mut payments = Db::<S>::queued_payments(txn, key, coin).unwrap();
    if payments.is_empty() {
      return vec![];
    }

    loop {
      // inputs must be >= (payments - operating costs)
      // Accordingly, (inputs + operating costs) must be >= payments
      let value_fulfillable = value_of_outputs + *operating_costs;

      // Drop to just the payments we can currently fulfill
      {
        let mut can_handle = 0;
        let mut value_used = 0;
        for payment in &payments {
          value_used += payment.balance().amount.0;
          if value_fulfillable < value_used {
            break;
          }
          can_handle += 1;
        }

        let remaining_payments = payments.drain(can_handle ..).collect::<Vec<_>>();
        // Restore the rest to the database
        Db::<S>::set_queued_payments(txn, key, coin, &remaining_payments);
      }

      // If these payments are worth less than the operating costs, immediately drop them
      let payments_value = payments.iter().map(|payment| payment.balance().amount.0).sum::<u64>();
      if (!payments.is_empty()) && (payments_value <= *operating_costs) {
        *operating_costs -= payments_value;
        Db::<S>::set_operating_costs(txn, coin, Amount(*operating_costs));

        // Reset payments to the queued payments
        payments = Db::<S>::queued_payments(txn, key, coin).unwrap();
        // If there's no more payments, stop looking for which payments we should fulfill
        if payments.is_empty() {
          return vec![];
        }
        // Find which of these we should handle
        continue;
      }

      return payments;
    }
  }

  async fn step(
    &self,
    txn: &mut (impl Send + DbTxn),
    active_keys: &[(KeyFor<S>, LifetimeStage)],
    block: &BlockFor<S>,
    key: KeyFor<S>,
  ) -> Result<Vec<EventualityFor<S>>, <Self as SchedulerTrait<S>>::EphemeralError> {
    let mut eventualities = vec![];

    let key_for_change = match active_keys[0].1 {
      LifetimeStage::ActiveYetNotReporting => {
        panic!("expected to fulfill payments despite not reporting for the oldest key")
      }
      LifetimeStage::Active => active_keys[0].0,
      LifetimeStage::UsingNewForChange | LifetimeStage::Forwarding | LifetimeStage::Finishing => {
        active_keys[1].0
      }
    };
    let branch_address = P::branch_address(key);

    'coin: for coin in S::NETWORK.coins() {
      // Perform any input aggregation we should
      eventualities
        .append(&mut self.aggregate_inputs(txn, block, key_for_change, key, coin).await?);

      // Fetch the operating costs/outputs
      let mut operating_costs = Db::<S>::operating_costs(txn, coin).0;
      let outputs = Db::<S>::outputs(txn, key, coin).unwrap();
      if outputs.is_empty() {
        continue;
      }

      // Fetch the fulfillable payments
      let payments = Self::fulfillable_payments(
        txn,
        &mut operating_costs,
        key,
        coin,
        outputs.iter().map(|output| output.balance().amount.0).sum(),
      );
      if payments.is_empty() {
        continue;
      }

      // If this is our only key, we should be able to fulfill all payments
      // Else, we'd be insolvent
      if active_keys.len() == 1 {
        assert!(Db::<S>::queued_payments(txn, key, coin).unwrap().is_empty());
      }

      // Create a tree to fulfill the payments
      let mut tree = vec![P::tree(&payments)];

      // Create the transaction for the root of the tree
      let mut branch_outputs = {
        // Try creating this transaction twice, once with a change output and once with increased
        // operating costs to ensure a change output (as necessary to meet the requirements of the
        // scanner API)
        let mut planned_outer = None;
        let starting_operating_costs = operating_costs;
        for i in 0 .. 2 {
          let Some(planned) = self
            .planner
            .plan_transaction_with_fee_amortization(
              &mut operating_costs,
              block,
              outputs.clone(),
              tree[0]
                .payments::<S>(coin, &branch_address, tree[0].value())
                .expect("payments were dropped despite providing an input of the needed value"),
              Some(key_for_change),
            )
            .await?
          else {
            /*
              This should trip on the first iteration or not at all.
              `plan_transaction_with_fee_amortization` will always return a transaction with at
              least one output, either a payment or a change. If it did so on the first iteration,
              then on the second iteration we know for sure we will be able to create one change
              output.
            */
            assert_eq!(i, 0);
            // This doesn't have inputs even worth aggregating so drop the entire tree
            Db::<S>::set_operating_costs(txn, coin, Amount(operating_costs));
            continue 'coin;
          };

          // If this doesn't have a change output, increase operating costs and try again
          if let Err(gap) = planned.has_change {
            /*
              Since we'll create a change output if it's worth at least dust, amortizing the
              additional amount needed to create a change output from the payments should solve
              this. If the new transaction can't afford those operating costs, then the payments
              should be amortized out, causing there to be a change or no transaction at all.
            */
            operating_costs = starting_operating_costs + gap.0;
            continue;
          }

          // Since this had a change output, move forward with it
          planned_outer = Some(planned);
          break;
        }
        let Some(mut planned) = planned_outer else {
          panic!("couldn't create a tree root with a change output")
        };
        // Clear the outputs since this planned transaction will consume all of them
        Db::<S>::set_outputs(txn, key, coin, &[]);
        Db::<S>::set_operating_costs(txn, coin, Amount(operating_costs));
        TransactionsToSign::<P::SignableTransaction>::send(txn, &key, &planned.signable);
        eventualities.push(planned.eventuality);

        // We accumulate the change output, but not the branches as we'll consume them momentarily
        Self::accumulate_outputs(
          txn,
          planned
            .auxilliary
            .0
            .iter()
            .filter(|output| output.kind() == OutputType::Change)
            .cloned()
            .collect(),
          false,
        );
        planned.auxilliary.0.retain(|output| output.kind() == OutputType::Branch);
        planned.auxilliary.0
      };

      // Now execute each layer of the tree
      tree = match tree.remove(0) {
        TreeTransaction::Leaves { .. } => vec![],
        TreeTransaction::Branch { children, .. } => children,
      };
      while !tree.is_empty() {
        // Sort the branch outputs by their value (high to low)
        branch_outputs.sort_by_key(|a| a.balance().amount.0);
        branch_outputs.reverse();
        // Sort the transactions we should create by their value so they share an order with the
        // branch outputs
        tree.sort_by_key(TreeTransaction::value);
        tree.reverse();

        // If we dropped any Branch outputs, drop the associated children
        tree.truncate(branch_outputs.len());
        assert_eq!(branch_outputs.len(), tree.len());

        let branch_outputs_for_this_layer = branch_outputs;
        let this_layer = tree;
        branch_outputs = vec![];
        tree = vec![];

        for (branch_output, tx) in branch_outputs_for_this_layer.into_iter().zip(this_layer) {
          assert_eq!(branch_output.kind(), OutputType::Branch);

          let Some(payments) =
            tx.payments::<S>(coin, &branch_address, branch_output.balance().amount.0)
          else {
            // If this output has become too small to satisfy this branch, drop it
            continue;
          };

          let branch_output_id = branch_output.id();
          let Some(mut planned) = self
            .planner
            .plan_transaction_with_fee_amortization(
              // Uses 0 as there's no operating costs to incur/amortize here
              &mut 0,
              block,
              vec![branch_output],
              payments,
              None,
            )
            .await?
          else {
            // This Branch isn't viable, so drop it (and its children)
            continue;
          };
          // Since we've made a TX spending this output, don't accumulate it later
          Db::<S>::set_already_accumulated_output(txn, &branch_output_id);
          TransactionsToSign::<P::SignableTransaction>::send(txn, &key, &planned.signable);
          eventualities.push(planned.eventuality);

          match tx {
            TreeTransaction::Leaves { .. } => {}
            // If this was a branch, handle its children
            TreeTransaction::Branch { mut children, .. } => {
              branch_outputs.append(&mut planned.auxilliary.0);
              tree.append(&mut children);
            }
          }
        }
      }
    }

    Ok(eventualities)
  }

  async fn flush_outputs(
    &self,
    txn: &mut (impl Send + DbTxn),
    eventualities: &mut KeyScopedEventualities<S>,
    block: &BlockFor<S>,
    from: KeyFor<S>,
    to: KeyFor<S>,
    coin: ExternalCoin,
  ) -> Result<(), <Self as SchedulerTrait<S>>::EphemeralError> {
    let from_bytes = from.to_bytes().as_ref().to_vec();
    // Ensure our inputs are aggregated
    eventualities
      .entry(from_bytes.clone())
      .or_insert(vec![])
      .append(&mut self.aggregate_inputs(txn, block, to, from, coin).await?);

    // Now that our inputs are aggregated, transfer all of them to the new key
    let mut operating_costs = Db::<S>::operating_costs(txn, coin).0;
    let outputs = Db::<S>::outputs(txn, from, coin).unwrap();
    if outputs.is_empty() {
      return Ok(());
    }
    let planned = self
      .planner
      .plan_transaction_with_fee_amortization(
        &mut operating_costs,
        block,
        outputs,
        vec![],
        Some(to),
      )
      .await?;
    /*
      Clear the outputs since either:
      1) The planned transaction will consume all of them
      2) They're worth less than the fee to forward them
    */
    Db::<S>::set_outputs(txn, from, coin, &[]);
    Db::<S>::set_operating_costs(txn, coin, Amount(operating_costs));
    let Some(planned) = planned else { return Ok(()) };

    TransactionsToSign::<P::SignableTransaction>::send(txn, &from, &planned.signable);
    eventualities.get_mut(&from_bytes).unwrap().push(planned.eventuality);
    Self::accumulate_outputs(txn, planned.auxilliary.0, false);

    Ok(())
  }
}

impl<S: ScannerFeed, P: TransactionPlanner<S, EffectedReceivedOutputs<S>>> SchedulerTrait<S>
  for Scheduler<S, P>
{
  type EphemeralError = P::EphemeralError;
  type SignableTransaction = P::SignableTransaction;

  fn activate_key(txn: &mut impl DbTxn, key: KeyFor<S>) {
    for coin in S::NETWORK.coins() {
      assert!(Db::<S>::outputs(txn, key, coin).is_none());
      Db::<S>::set_outputs(txn, key, coin, &[]);
      assert!(Db::<S>::queued_payments(txn, key, coin).is_none());
      Db::<S>::set_queued_payments(txn, key, coin, &[]);
    }
  }

  fn flush_key(
    &self,
    txn: &mut (impl Send + DbTxn),
    block: &BlockFor<S>,
    retiring_key: KeyFor<S>,
    new_key: KeyFor<S>,
  ) -> impl Send + Future<Output = Result<KeyScopedEventualities<S>, Self::EphemeralError>> {
    async move {
      let mut eventualities = HashMap::new();
      for coin in S::NETWORK.coins() {
        // Move the payments to the new key
        {
          let still_queued = Db::<S>::queued_payments(txn, retiring_key, coin).unwrap();
          let mut new_queued = Db::<S>::queued_payments(txn, new_key, coin).unwrap();

          let mut queued = still_queued;
          queued.append(&mut new_queued);

          Db::<S>::set_queued_payments(txn, retiring_key, coin, &[]);
          Db::<S>::set_queued_payments(txn, new_key, coin, &queued);
        }

        // Move the outputs to the new key
        self.flush_outputs(txn, &mut eventualities, block, retiring_key, new_key, coin).await?;
      }
      Ok(eventualities)
    }
  }

  fn retire_key(txn: &mut impl DbTxn, key: KeyFor<S>) {
    for coin in S::NETWORK.coins() {
      assert_eq!(Db::<S>::outputs(txn, key, coin).unwrap(), vec![]);
      Db::<S>::del_outputs(txn, key, coin);
      assert!(Db::<S>::queued_payments(txn, key, coin).unwrap().is_empty());
      Db::<S>::del_queued_payments(txn, key, coin);
    }
  }

  fn update(
    &self,
    txn: &mut (impl Send + DbTxn),
    block: &BlockFor<S>,
    active_keys: &[(KeyFor<S>, LifetimeStage)],
    update: SchedulerUpdate<S>,
  ) -> impl Send + Future<Output = Result<KeyScopedEventualities<S>, Self::EphemeralError>> {
    async move {
      Self::accumulate_outputs(txn, update.outputs().to_vec(), true);

      // Fulfill the payments we prior couldn't
      let mut eventualities = HashMap::new();
      for (key, _stage) in active_keys {
        assert!(
          eventualities
            .insert(
              key.to_bytes().as_ref().to_vec(),
              self.step(txn, active_keys, block, *key).await?
            )
            .is_none()
        );
      }

      // If this key has been flushed, forward all outputs
      match active_keys[0].1 {
        LifetimeStage::ActiveYetNotReporting |
        LifetimeStage::Active |
        LifetimeStage::UsingNewForChange => {}
        LifetimeStage::Forwarding | LifetimeStage::Finishing => {
          for coin in S::NETWORK.coins() {
            self
              .flush_outputs(
                txn,
                &mut eventualities,
                block,
                active_keys[0].0,
                active_keys[1].0,
                coin,
              )
              .await?;
          }
        }
      }

      // Create the transactions for the forwards/returns
      {
        let mut planned_txs = vec![];
        for forward in update.forwards() {
          let key = forward.key();

          assert_eq!(active_keys.len(), 2);
          assert_eq!(active_keys[0].1, LifetimeStage::Forwarding);
          assert_eq!(active_keys[1].1, LifetimeStage::Active);
          let forward_to_key = active_keys[1].0;

          let Some(plan) = self
            .planner
            .plan_transaction_with_fee_amortization(
              // This uses 0 for the operating costs as we don't incur any here
              // If the output can't pay for itself to be forwarded, we simply drop it
              &mut 0,
              block,
              vec![forward.clone()],
              vec![Payment::new(P::forwarding_address(forward_to_key), forward.balance())],
              None,
            )
            .await?
          else {
            continue;
          };
          planned_txs.push((key, plan));
        }
        for to_return in update.returns() {
          let key = to_return.output().key();
          let out_instruction =
            Payment::new(to_return.address().clone(), to_return.output().balance());
          let Some(plan) = self
            .planner
            .plan_transaction_with_fee_amortization(
              // This uses 0 for the operating costs as we don't incur any here
              // If the output can't pay for itself to be returned, we simply drop it
              &mut 0,
              block,
              vec![to_return.output().clone()],
              vec![out_instruction],
              None,
            )
            .await?
          else {
            continue;
          };
          planned_txs.push((key, plan));
        }

        for (key, planned_tx) in planned_txs {
          // Send the transactions off for signing
          TransactionsToSign::<P::SignableTransaction>::send(txn, &key, &planned_tx.signable);

          // Insert the Eventualities into the result
          eventualities.get_mut(key.to_bytes().as_ref()).unwrap().push(planned_tx.eventuality);
        }

        Ok(eventualities)
      }
    }
  }

  fn fulfill(
    &self,
    txn: &mut (impl Send + DbTxn),
    block: &BlockFor<S>,
    active_keys: &[(KeyFor<S>, LifetimeStage)],
    payments: Vec<Payment<AddressFor<S>>>,
  ) -> impl Send + Future<Output = Result<KeyScopedEventualities<S>, Self::EphemeralError>> {
    async move {
      // Find the key to filfill these payments with
      let fulfillment_key = match active_keys[0].1 {
        LifetimeStage::ActiveYetNotReporting => {
          panic!("expected to fulfill payments despite not reporting for the oldest key")
        }
        LifetimeStage::Active | LifetimeStage::UsingNewForChange => active_keys[0].0,
        LifetimeStage::Forwarding | LifetimeStage::Finishing => active_keys[1].0,
      };

      // Queue the payments for this key
      for coin in S::NETWORK.coins() {
        let mut queued_payments = Db::<S>::queued_payments(txn, fulfillment_key, coin).unwrap();
        queued_payments
          .extend(payments.iter().filter(|payment| payment.balance().coin == coin).cloned());
        Db::<S>::set_queued_payments(txn, fulfillment_key, coin, &queued_payments);
      }

      // Handle the queued payments
      Ok(HashMap::from([(
        fulfillment_key.to_bytes().as_ref().to_vec(),
        self.step(txn, active_keys, block, fulfillment_key).await?,
      )]))
    }
  }
}

#[cfg(test)]
mod tests {
  extern crate alloc;

  use super::*;
  use alloc::sync::Arc;
  use std::sync::Mutex;
  use ciphersuite::WrappedGroup as _;
  use dalek_ff_group::{Ed25519, EdwardsPoint};
  use scheduler_test_primitives::*;
  use serai_db::{Db as _, MemDb};
  use utxo_scheduler_primitives::TransactionPlanner;

  #[derive(Default)]
  struct ChainingTestPlanner {
    /// This holds the outputs predicted by the planner, shared with the tests since the scheduler
    /// owns the planner.
    ///
    /// Since we usually have to look for an output using the `find_output_by_amount()` helper,
    /// we need to ensure this list does not hold duplicate amount outputs by asserting its content.
    predicted_outputs: Arc<Mutex<Vec<TestOutput>>>,
  }

  impl TransactionPlanner<TestFeed, EffectedReceivedOutputs<TestFeed>> for ChainingTestPlanner {
    type EphemeralError = ();

    type SignableTransaction = TestSignableTransaction;

    const MAX_INPUTS: usize = 3;

    const MAX_OUTPUTS: usize = 3;

    fn branch_address(_key: KeyFor<TestFeed>) -> AddressFor<TestFeed> {
      TestAddress(u32::MAX)
    }

    fn change_address(_key: KeyFor<TestFeed>) -> AddressFor<TestFeed> {
      todo!()
    }

    fn forwarding_address(key: KeyFor<TestFeed>) -> AddressFor<TestFeed> {
      let bytes = key.to_bytes();
      TestAddress(u32::from_le_bytes(bytes.as_ref()[.. 4].try_into().unwrap()))
    }

    fn calculate_fee(
      &self,
      _reference_block: &BlockFor<TestFeed>,
      _inputs: Vec<OutputFor<TestFeed>>,
      payments: Vec<Payment<AddressFor<TestFeed>>>,
      change: Option<KeyFor<TestFeed>>,
    ) -> impl Send + Future<Output = Result<Amount, Self::EphemeralError>> {
      let outputs_n = if change.is_some() { payments.len() + 1 } else { payments.len() };
      let fee: u64 = (outputs_n * 5 + 10).try_into().unwrap();

      async move { Ok(Amount(fee)) }
    }

    fn plan(
      &self,
      reference_block: &BlockFor<TestFeed>,
      inputs: Vec<OutputFor<TestFeed>>,
      payments: Vec<Payment<AddressFor<TestFeed>>>,
      change: Option<KeyFor<TestFeed>>,
    ) -> impl Send
    + Future<
      Output = Result<
        PlannedTransaction<TestFeed, Self::SignableTransaction, EffectedReceivedOutputs<TestFeed>>,
        Self::EphemeralError,
      >,
    > {
      async move {
        let key = inputs[0].key;
        let mut predicted_outputs = vec![];

        for payment in &payments {
          if *payment.address() == Self::branch_address(key) {
            predicted_outputs.push(chaining_test_output(
              OutputType::Branch,
              key,
              payment.balance().amount.0,
            ));
          }
        }

        if let Some(change_key) = change &&
          change_key == key
        {
          let inputs_sum: u64 = inputs.iter().map(|input| input.amount).sum();
          let payments_sum: u64 = payments.iter().map(|payment| payment.balance().amount.0).sum();
          let fee_amount =
            self.calculate_fee(reference_block, inputs.clone(), payments.clone(), change).await?.0;
          let change_amount = inputs_sum - payments_sum - fee_amount;
          predicted_outputs.push(chaining_test_output(OutputType::Change, key, change_amount));
        }

        self.predicted_outputs.lock().unwrap().extend(predicted_outputs.clone());

        Ok(PlannedTransaction {
          signable: TestSignableTransaction {
            payments: payments
              .iter()
              .map(|p| (p.address().clone(), p.balance().amount.0))
              .collect(),
            change: change.is_some(),
          },
          eventuality: TestEventuality,
          auxilliary: EffectedReceivedOutputs(predicted_outputs),
        })
      }
    }
  }

  fn without_id(outputs: &[TestOutput]) -> Vec<(OutputType, EdwardsPoint, u64)> {
    outputs.iter().map(|o| (o.kind, o.key, o.amount)).collect()
  }

  /// Finds an output by amount in the predicted outputs list.
  /// Panics unless exactly one matches.
  fn find_output_by_amount(
    predicted_outputs: &Arc<Mutex<Vec<TestOutput>>>,
    amount: u64,
  ) -> TestOutput {
    let filtered: Vec<TestOutput> = predicted_outputs
      .lock()
      .unwrap()
      .iter()
      .filter(|output| output.amount == amount)
      .cloned()
      .collect();
    let filtered_len = filtered.len();

    assert_eq!(
      filtered_len, 1,
      "expected exactly one predicted output with amount {amount}, found {filtered_len}"
    );

    filtered.into_iter().next().unwrap()
  }

  mod fulfill {
    use super::*;

    #[tokio::test]
    async fn pays_with_enough_outputs() {
      let mut db = MemDb::new();
      let mut txn = db.txn();
      let key = Ed25519::generator();

      Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, key);
      let initial_outputs = chaining_test_outputs(OutputType::External, key, &[1000]);
      Db::<TestFeed>::set_outputs(&mut txn, key, ExternalCoin::Monero, &initial_outputs);

      let scheduler = Scheduler::new(ChainingTestPlanner::default());
      let eventualities = scheduler
        .fulfill(&mut txn, &TestBlock, &[(key, LifetimeStage::Active)], payments(1))
        .await
        .unwrap();
      assert_eq!(eventualities.len(), 1);
      let key_eventualities = &eventualities[key.to_bytes().as_ref()];
      assert_eq!(key_eventualities.len(), 1);

      let outputs = Db::<TestFeed>::outputs(&txn, key, ExternalCoin::Monero).unwrap();
      assert_eq!(without_id(&outputs), [(OutputType::Change, key, 900)]);

      let queued_payments =
        Db::<TestFeed>::queued_payments(&txn, key, ExternalCoin::Monero).unwrap();
      assert!(queued_payments.is_empty());

      let tx_to_sign =
        TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key).unwrap();
      assert_eq!(tx_to_sign.payments, [(TestAddress(0), 80)]);
      assert!(tx_to_sign.change);

      let tx_to_sign = TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key);
      assert!(tx_to_sign.is_none());

      let operating_costs = Db::<TestFeed>::operating_costs(&txn, ExternalCoin::Monero);
      assert_eq!(operating_costs, Amount(0));
    }

    #[tokio::test]
    async fn plan_retries_if_no_change_on_first_iter() {
      let mut db = MemDb::new();
      let mut txn = db.txn();
      let key = Ed25519::generator();

      Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, key);

      Db::<TestFeed>::set_outputs(
        &mut txn,
        key,
        ExternalCoin::Monero,
        &chaining_test_outputs(OutputType::External, key, &[105]),
      );

      let scheduler = Scheduler::new(ChainingTestPlanner::default());
      let eventualities = scheduler
        .fulfill(&mut txn, &TestBlock, &[(key, LifetimeStage::Active)], vec![payment(0, 100)])
        .await
        .unwrap();
      assert_eq!(eventualities.len(), 1);

      let key_eventualities = &eventualities[key.to_bytes().as_ref()];
      assert_eq!(key_eventualities.len(), 1);

      let outputs = Db::<TestFeed>::outputs(&txn, key, ExternalCoin::Monero).unwrap();
      assert_eq!(without_id(&outputs), [(OutputType::Change, key, 10)]);

      let queued_payments =
        Db::<TestFeed>::queued_payments(&txn, key, ExternalCoin::Monero).unwrap();
      assert!(queued_payments.is_empty());

      let tx_to_sign =
        TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key).unwrap();
      assert_eq!(tx_to_sign.payments, vec![(TestAddress(0), 75)]);
      assert!(tx_to_sign.change);

      let tx_to_sign = TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key);
      assert!(tx_to_sign.is_none());

      let operating_costs = Db::<TestFeed>::operating_costs(&txn, ExternalCoin::Monero);
      assert_eq!(operating_costs, Amount(0));
    }

    #[tokio::test]
    async fn more_payments_than_max_per_tx_splits_them_into_a_tree() {
      let mut db = MemDb::new();
      let mut txn = db.txn();
      let key = Ed25519::generator();

      Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, key);
      let initial_outputs = chaining_test_outputs(OutputType::External, key, &[2000]);
      Db::<TestFeed>::set_outputs(&mut txn, key, ExternalCoin::Monero, &initial_outputs);

      let scheduler = Scheduler::new(ChainingTestPlanner::default());
      let eventualities = scheduler
        .fulfill(&mut txn, &TestBlock, &[(key, LifetimeStage::Active)], payments(4))
        .await
        .unwrap();
      assert_eq!(eventualities.len(), 1);
      let key_eventualities = &eventualities[key.to_bytes().as_ref()];
      assert_eq!(key_eventualities.len(), 3);

      let outputs = Db::<TestFeed>::outputs(&txn, key, ExternalCoin::Monero).unwrap();
      assert_eq!(without_id(&outputs), [(OutputType::Change, key, 1000)]);

      let queued_payments =
        Db::<TestFeed>::queued_payments(&txn, key, ExternalCoin::Monero).unwrap();
      assert!(queued_payments.is_empty());

      let tx_to_sign =
        TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key).unwrap();
      assert_eq!(tx_to_sign.payments, [(TestAddress(u32::MAX), 587), (TestAddress(u32::MAX), 388)]);
      assert!(tx_to_sign.change);

      let tx_to_sign =
        TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key).unwrap();
      assert_eq!(
        tx_to_sign.payments,
        [(TestAddress(2), 287), (TestAddress(1), 188), (TestAddress(0), 87)]
      );
      assert!(!tx_to_sign.change);

      let tx_to_sign =
        TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key).unwrap();
      assert_eq!(tx_to_sign.payments, [(TestAddress(3), 373)]);
      assert!(!tx_to_sign.change);

      let tx_to_sign = TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key);
      assert!(tx_to_sign.is_none());

      let operating_costs = Db::<TestFeed>::operating_costs(&txn, ExternalCoin::Monero);
      assert_eq!(operating_costs, Amount(0));
    }

    #[tokio::test]
    async fn branch_too_small_for_its_fee_is_dropped() {
      let mut db = MemDb::new();
      let mut txn = db.txn();
      let key = Ed25519::generator();

      Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, key);
      let initial_outputs = chaining_test_outputs(OutputType::External, key, &[2000]);
      Db::<TestFeed>::set_outputs(&mut txn, key, ExternalCoin::Monero, &initial_outputs);

      let scheduler = Scheduler::new(ChainingTestPlanner::default());
      let eventualities = scheduler
        .fulfill(
          &mut txn,
          &TestBlock,
          &[(key, LifetimeStage::Active)],
          vec![payment(0, 100), payment(1, 200), payment(2, 300), payment(3, 30)],
        )
        .await
        .unwrap();
      assert_eq!(eventualities.len(), 1);
      let key_eventualities = &eventualities[key.to_bytes().as_ref()];
      assert_eq!(key_eventualities.len(), 2);

      let outputs = Db::<TestFeed>::outputs(&txn, key, ExternalCoin::Monero).unwrap();
      assert_eq!(without_id(&outputs), [(OutputType::Change, key, 1370)]);

      let queued_payments =
        Db::<TestFeed>::queued_payments(&txn, key, ExternalCoin::Monero).unwrap();
      assert!(queued_payments.is_empty());

      let tx_to_sign =
        TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key).unwrap();
      assert_eq!(tx_to_sign.payments, [(TestAddress(u32::MAX), 587), (TestAddress(u32::MAX), 18)]);
      assert!(tx_to_sign.change);

      let tx_to_sign =
        TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key).unwrap();
      assert_eq!(
        tx_to_sign.payments,
        [(TestAddress(2), 287), (TestAddress(1), 188), (TestAddress(0), 87)]
      );
      assert!(!tx_to_sign.change);

      let tx_to_sign = TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key);
      assert!(tx_to_sign.is_none());

      let operating_costs = Db::<TestFeed>::operating_costs(&txn, ExternalCoin::Monero);
      assert_eq!(operating_costs, Amount(0));
    }

    #[tokio::test]
    async fn payment_uses_aggregated_output_immediately() {
      let mut db = MemDb::new();
      let mut txn = db.txn();
      let key = Ed25519::generator();

      Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, key);
      let initial_outputs = chaining_test_outputs(OutputType::External, key, &[300, 300, 300, 100]);
      Db::<TestFeed>::set_outputs(&mut txn, key, ExternalCoin::Monero, &initial_outputs);

      let scheduler = Scheduler::new(ChainingTestPlanner::default());
      let eventualities = scheduler
        .fulfill(&mut txn, &TestBlock, &[(key, LifetimeStage::Active)], vec![payment(0, 500)])
        .await
        .unwrap();
      assert_eq!(eventualities.len(), 1);
      let key_eventualities = &eventualities[key.to_bytes().as_ref()];
      assert_eq!(key_eventualities.len(), 2);

      let outputs = Db::<TestFeed>::outputs(&txn, key, ExternalCoin::Monero).unwrap();
      assert_eq!(without_id(&outputs), [(OutputType::Change, key, 500)]);

      let queued_payments =
        Db::<TestFeed>::queued_payments(&txn, key, ExternalCoin::Monero).unwrap();
      assert!(queued_payments.is_empty());

      let tx_to_sign =
        TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key).unwrap();
      assert_eq!(tx_to_sign.payments, []);
      assert!(tx_to_sign.change);

      let tx_to_sign =
        TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key).unwrap();
      assert_eq!(tx_to_sign.payments, [(TestAddress(0), 465)]);
      assert!(tx_to_sign.change);

      let tx_to_sign = TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key);
      assert!(tx_to_sign.is_none());

      let operating_costs = Db::<TestFeed>::operating_costs(&txn, ExternalCoin::Monero);
      assert_eq!(operating_costs, Amount(0));
    }

    // With a single key, remaining queued payments mean insolvency.
    // Transaction-chaining asserts against this.
    #[should_panic(expected = "Db::<S>::queued_payments(txn, key, coin).unwrap().is_empty()")]
    #[tokio::test]
    async fn outputs_that_partly_afford_payments_on_single_key_panics() {
      let mut db = MemDb::new();
      let mut txn = db.txn();
      let key = Ed25519::generator();

      Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, key);
      Db::<TestFeed>::set_outputs(
        &mut txn,
        key,
        ExternalCoin::Monero,
        &[chaining_test_output(OutputType::External, key, 250)],
      );

      let scheduler = Scheduler::new(ChainingTestPlanner::default());
      scheduler
        .fulfill(
          &mut txn,
          &TestBlock,
          &[(key, LifetimeStage::Active)],
          vec![payment(0, 100), payment(1, 200), payment(2, 50)],
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn change_to_new_key_not_immediately_stored() {
      let mut db = MemDb::new();
      let mut txn = db.txn();
      let old_key = Ed25519::generator();
      let new_key = old_key + old_key;

      Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, old_key);
      Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, new_key);

      let old_key_initial_outputs = chaining_test_outputs(OutputType::External, old_key, &[1000]);
      Db::<TestFeed>::set_outputs(
        &mut txn,
        old_key,
        ExternalCoin::Monero,
        &old_key_initial_outputs,
      );

      let new_key_initial_outputs = chaining_test_outputs(OutputType::External, new_key, &[1000]);
      Db::<TestFeed>::set_outputs(
        &mut txn,
        new_key,
        ExternalCoin::Monero,
        &new_key_initial_outputs,
      );

      let scheduler = Scheduler::new(ChainingTestPlanner::default());
      let eventualities = scheduler
        .fulfill(
          &mut txn,
          &TestBlock,
          &[(old_key, LifetimeStage::UsingNewForChange), (new_key, LifetimeStage::Active)],
          vec![payment(0, 500)],
        )
        .await
        .unwrap();
      assert_eq!(eventualities.len(), 1);
      let old_key_eventualities = &eventualities[old_key.to_bytes().as_ref()];
      assert_eq!(old_key_eventualities.len(), 1);

      let old_key_outputs = Db::<TestFeed>::outputs(&txn, old_key, ExternalCoin::Monero).unwrap();
      assert_eq!(without_id(&old_key_outputs), []);
      let new_key_outputs = Db::<TestFeed>::outputs(&txn, new_key, ExternalCoin::Monero).unwrap();
      assert_eq!(new_key_outputs, new_key_initial_outputs);

      let old_key_tx_to_sign =
        TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &old_key).unwrap();
      assert_eq!(old_key_tx_to_sign.payments, [(TestAddress(0), 480)]);
      assert!(old_key_tx_to_sign.change);

      let old_key_tx_to_sign =
        TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &old_key);
      assert!(old_key_tx_to_sign.is_none());

      let new_key_tx_to_sign =
        TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &new_key);
      assert!(new_key_tx_to_sign.is_none());

      let operating_costs = Db::<TestFeed>::operating_costs(&txn, ExternalCoin::Monero);
      assert_eq!(operating_costs, Amount(0));

      let eventualities = scheduler
        .update(
          &mut txn,
          &TestBlock,
          &[(old_key, LifetimeStage::UsingNewForChange), (new_key, LifetimeStage::Active)],
          SchedulerUpdate::new(
            chaining_test_outputs(OutputType::Change, new_key, &[500]),
            vec![],
            vec![],
          ),
        )
        .await
        .unwrap();
      assert_eq!(eventualities.len(), 2);
      let old_key_eventualities = &eventualities[old_key.to_bytes().as_ref()];
      assert_eq!(old_key_eventualities.len(), 0);
      let new_key_eventualities = &eventualities[new_key.to_bytes().as_ref()];
      assert_eq!(new_key_eventualities.len(), 0);

      let old_key_outputs = Db::<TestFeed>::outputs(&txn, old_key, ExternalCoin::Monero).unwrap();
      assert_eq!(without_id(&old_key_outputs), []);
      let new_key_outputs = Db::<TestFeed>::outputs(&txn, new_key, ExternalCoin::Monero).unwrap();
      assert_eq!(
        without_id(&new_key_outputs),
        [(OutputType::External, new_key, 1000), (OutputType::Change, new_key, 500)]
      );

      let old_key_tx_to_sign =
        TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &old_key);
      assert!(old_key_tx_to_sign.is_none());

      let new_key_tx_to_sign =
        TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &new_key);
      assert!(new_key_tx_to_sign.is_none());

      let operating_costs = Db::<TestFeed>::operating_costs(&txn, ExternalCoin::Monero);
      assert_eq!(operating_costs, Amount(0));
    }

    #[tokio::test]
    async fn retiring_key_pays_what_it_can_and_queues_rest() {
      let mut db = MemDb::new();
      let mut txn = db.txn();
      let old_key = Ed25519::generator();
      let new_key = old_key + old_key;

      Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, old_key);
      Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, new_key);
      Db::<TestFeed>::set_outputs(
        &mut txn,
        old_key,
        ExternalCoin::Monero,
        &chaining_test_outputs(OutputType::External, old_key, &[250]),
      );

      let scheduler = Scheduler::new(ChainingTestPlanner::default());
      let eventualities = scheduler
        .fulfill(
          &mut txn,
          &TestBlock,
          &[(old_key, LifetimeStage::UsingNewForChange), (new_key, LifetimeStage::Active)],
          vec![payment(0, 100), payment(1, 200), payment(2, 50)],
        )
        .await
        .unwrap();
      assert_eq!(eventualities.len(), 1);

      let old_key_eventualities = &eventualities[old_key.to_bytes().as_ref()];
      assert_eq!(old_key_eventualities.len(), 1);

      let old_key_outputs = Db::<TestFeed>::outputs(&txn, old_key, ExternalCoin::Monero).unwrap();
      assert_eq!(old_key_outputs, []);
      let new_key_outputs = Db::<TestFeed>::outputs(&txn, new_key, ExternalCoin::Monero).unwrap();
      assert_eq!(new_key_outputs, []);

      let old_key_queued_payments =
        Db::<TestFeed>::queued_payments(&txn, old_key, ExternalCoin::Monero).unwrap();
      let (old_key_queued_addresses, old_key_queued_amounts) =
        get_addresses_and_amounts(&old_key_queued_payments);
      assert_eq!(old_key_queued_addresses, vec![TestAddress(1), TestAddress(2)]);
      assert_eq!(old_key_queued_amounts, vec![200, 50]);
      let new_key_queued_payments =
        Db::<TestFeed>::queued_payments(&txn, new_key, ExternalCoin::Monero).unwrap();
      assert!(new_key_queued_payments.is_empty());

      let old_key_tx_to_sign =
        TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &old_key).unwrap();
      // TODO: `100 - TestSignableTransaction::calculate_fee()`, instead of hardcoding `80`
      // This may be best done by having a helper for `calculate_fee`,
      // with a simpler set of arguments
      assert_eq!(old_key_tx_to_sign.payments, vec![(TestAddress(0), 80)]);
      assert!(old_key_tx_to_sign.change);

      let old_key_tx_to_sign =
        TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &old_key);
      assert!(old_key_tx_to_sign.is_none());

      let new_key_tx_to_sign =
        TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &new_key);
      assert!(new_key_tx_to_sign.is_none());

      let operating_costs = Db::<TestFeed>::operating_costs(&txn, ExternalCoin::Monero);
      assert_eq!(operating_costs, Amount(0));
    }

    #[tokio::test]
    async fn payments_queued_if_retiring_key_cannot_afford_any() {
      let mut db = MemDb::new();
      let mut txn = db.txn();
      let old_key = Ed25519::generator();
      let new_key = old_key + old_key;

      Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, old_key);
      Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, new_key);

      let old_key_initial_outputs = chaining_test_outputs(OutputType::External, old_key, &[1000]);

      Db::<TestFeed>::set_outputs(
        &mut txn,
        old_key,
        ExternalCoin::Monero,
        &old_key_initial_outputs,
      );

      let scheduler = Scheduler::new(ChainingTestPlanner::default());
      let eventualities = scheduler
        .fulfill(
          &mut txn,
          &TestBlock,
          &[(old_key, LifetimeStage::UsingNewForChange), (new_key, LifetimeStage::Active)],
          vec![payment(0, 1001)],
        )
        .await
        .unwrap();
      assert_eq!(eventualities.len(), 1);

      let old_key_eventualities = &eventualities[old_key.to_bytes().as_ref()];
      assert_eq!(old_key_eventualities.len(), 0);

      let old_key_outputs = Db::<TestFeed>::outputs(&txn, old_key, ExternalCoin::Monero).unwrap();
      assert_eq!(old_key_outputs, old_key_initial_outputs);
      let new_key_outputs = Db::<TestFeed>::outputs(&txn, new_key, ExternalCoin::Monero).unwrap();
      assert_eq!(new_key_outputs, []);

      let old_key_queued_payments =
        Db::<TestFeed>::queued_payments(&txn, old_key, ExternalCoin::Monero).unwrap();
      let (old_key_queued_addresses, old_key_queued_amounts) =
        get_addresses_and_amounts(&old_key_queued_payments);
      assert_eq!(old_key_queued_addresses, vec![TestAddress(0)]);
      assert_eq!(old_key_queued_amounts, vec![1001]);
      let new_key_queued_payments =
        Db::<TestFeed>::queued_payments(&txn, new_key, ExternalCoin::Monero).unwrap();
      assert!(new_key_queued_payments.is_empty());

      let old_key_tx_to_sign =
        TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &old_key);
      assert!(old_key_tx_to_sign.is_none());

      let new_key_tx_to_sign =
        TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &new_key);
      assert!(new_key_tx_to_sign.is_none());

      let operating_costs = Db::<TestFeed>::operating_costs(&txn, ExternalCoin::Monero);
      assert_eq!(operating_costs, Amount(0));
    }

    #[tokio::test]
    async fn retiring_key_no_longer_pays() {
      for stage in [LifetimeStage::Forwarding, LifetimeStage::Finishing] {
        let mut db = MemDb::new();
        let mut txn = db.txn();
        let old_key = Ed25519::generator();
        let new_key = Ed25519::generator() + Ed25519::generator();

        Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, old_key);
        Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, new_key);
        Db::<TestFeed>::set_outputs(
          &mut txn,
          old_key,
          ExternalCoin::Monero,
          &chaining_test_outputs(OutputType::External, old_key, &[1000]),
        );
        Db::<TestFeed>::set_outputs(
          &mut txn,
          new_key,
          ExternalCoin::Monero,
          &chaining_test_outputs(OutputType::External, new_key, &[1000]),
        );

        let scheduler = Scheduler::new(ChainingTestPlanner::default());
        let eventualities = scheduler
          .fulfill(
            &mut txn,
            &TestBlock,
            &[(old_key, stage), (new_key, LifetimeStage::Active)],
            vec![payment(0, 100)],
          )
          .await
          .unwrap();
        assert_eq!(eventualities.len(), 1, "{stage:?}");

        let new_key_eventualities = eventualities
          .get(new_key.to_bytes().as_ref())
          .unwrap_or_else(|| panic!("no entry found for key: {stage:?}"));
        assert_eq!(new_key_eventualities.len(), 1, "{stage:?}");

        let old_key_outputs = Db::<TestFeed>::outputs(&txn, old_key, ExternalCoin::Monero).unwrap();
        assert_eq!(
          without_id(&old_key_outputs),
          [(OutputType::External, old_key, 1000)],
          "{stage:?}"
        );
        let new_key_outputs = Db::<TestFeed>::outputs(&txn, new_key, ExternalCoin::Monero).unwrap();
        assert_eq!(without_id(&new_key_outputs), [(OutputType::Change, new_key, 900)], "{stage:?}");

        let old_key_queued_payments =
          Db::<TestFeed>::queued_payments(&txn, old_key, ExternalCoin::Monero).unwrap();
        assert!(old_key_queued_payments.is_empty(), "{stage:?}");
        let new_key_queued_payments =
          Db::<TestFeed>::queued_payments(&txn, new_key, ExternalCoin::Monero).unwrap();
        assert!(new_key_queued_payments.is_empty(), "{stage:?}");

        let old_key_tx_to_sign =
          TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &old_key);
        assert!(old_key_tx_to_sign.is_none(), "{stage:?}");

        let new_key_tx_to_sign =
          TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &new_key).unwrap();
        assert_eq!(new_key_tx_to_sign.payments, vec![(TestAddress(0), 80)], "{stage:?}");
        assert!(new_key_tx_to_sign.change, "{stage:?}");

        let new_key_tx_to_sign =
          TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &new_key);
        assert!(new_key_tx_to_sign.is_none(), "{stage:?}");

        let operating_costs = Db::<TestFeed>::operating_costs(&txn, ExternalCoin::Monero);
        assert_eq!(operating_costs, Amount(0), "{stage:?}");
      }
    }

    #[tokio::test]
    async fn new_key_queues_payments_until_forwarded_outputs_arrive() {
      for stage in [LifetimeStage::Forwarding, LifetimeStage::Finishing] {
        let mut db = MemDb::new();
        let mut txn = db.txn();
        let old_key = Ed25519::generator();
        let new_key = Ed25519::generator() + Ed25519::generator();

        Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, old_key);
        Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, new_key);

        let old_key_initial_outputs = chaining_test_outputs(OutputType::External, old_key, &[1000]);

        Db::<TestFeed>::set_outputs(
          &mut txn,
          old_key,
          ExternalCoin::Monero,
          &old_key_initial_outputs,
        );

        let scheduler = Scheduler::new(ChainingTestPlanner::default());
        let eventualities = scheduler
          .fulfill(
            &mut txn,
            &TestBlock,
            &[(old_key, stage), (new_key, LifetimeStage::Active)],
            vec![payment(0, 200), payment(1, 100), payment(2, 300)],
          )
          .await
          .unwrap();
        assert_eq!(eventualities.len(), 1, "{stage:?}");

        let new_key_eventualities = eventualities
          .get(new_key.to_bytes().as_ref())
          .unwrap_or_else(|| panic!("no entry found for key: {stage:?}"));
        assert_eq!(new_key_eventualities.len(), 0, "{stage:?}");

        let eventualities = scheduler
          .fulfill(
            &mut txn,
            &TestBlock,
            &[(old_key, stage), (new_key, LifetimeStage::Active)],
            vec![payment(3, 50)],
          )
          .await
          .unwrap();
        assert_eq!(eventualities.len(), 1, "{stage:?}");

        let new_key_eventualities = eventualities
          .get(new_key.to_bytes().as_ref())
          .unwrap_or_else(|| panic!("no entry found for key: {stage:?}"));
        assert_eq!(new_key_eventualities.len(), 0, "{stage:?}");

        let old_key_outputs = Db::<TestFeed>::outputs(&txn, old_key, ExternalCoin::Monero).unwrap();
        assert_eq!(old_key_outputs, old_key_initial_outputs, "{stage:?}");
        let new_key_outputs = Db::<TestFeed>::outputs(&txn, new_key, ExternalCoin::Monero).unwrap();
        assert_eq!(new_key_outputs, [], "{stage:?}");

        let old_key_queued_payments =
          Db::<TestFeed>::queued_payments(&txn, old_key, ExternalCoin::Monero).unwrap();
        assert!(old_key_queued_payments.is_empty(), "{stage:?}");

        let new_key_queued_payments =
          Db::<TestFeed>::queued_payments(&txn, new_key, ExternalCoin::Monero).unwrap();
        let (new_key_queued_addresses, new_key_queued_amounts) =
          get_addresses_and_amounts(&new_key_queued_payments);
        assert_eq!(
          new_key_queued_addresses,
          [TestAddress(0), TestAddress(1), TestAddress(2), TestAddress(3)],
          "{stage:?}"
        );
        assert_eq!(new_key_queued_amounts, [200, 100, 300, 50], "{stage:?}");

        let old_key_tx_to_sign =
          TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &old_key);
        assert!(old_key_tx_to_sign.is_none(), "{stage:?}");

        let new_key_tx_to_sign =
          TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &new_key);
        assert!(new_key_tx_to_sign.is_none(), "{stage:?}");

        let operating_costs = Db::<TestFeed>::operating_costs(&txn, ExternalCoin::Monero);
        assert_eq!(operating_costs, Amount(0), "{stage:?}");
      }
    }
  }

  mod update {
    use scanner::Return;

    use super::*;

    #[tokio::test]
    async fn change_output_not_stored_twice_after_confirmed() {
      let mut db = MemDb::new();
      let mut txn = db.txn();
      let key = Ed25519::generator();

      Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, key);
      let initial_outputs = chaining_test_outputs(OutputType::External, key, &[1000]);
      Db::<TestFeed>::set_outputs(&mut txn, key, ExternalCoin::Monero, &initial_outputs);

      let scheduler = Scheduler::new(ChainingTestPlanner::default());
      let eventualities = scheduler
        .fulfill(&mut txn, &TestBlock, &[(key, LifetimeStage::Active)], vec![payment(0, 100)])
        .await
        .unwrap();
      assert_eq!(eventualities.len(), 1);
      let key_eventualities = &eventualities[key.to_bytes().as_ref()];
      assert_eq!(key_eventualities.len(), 1);

      let outputs_after_fulfill = Db::<TestFeed>::outputs(&txn, key, ExternalCoin::Monero).unwrap();
      assert_eq!(without_id(&outputs_after_fulfill), [(OutputType::Change, key, 900)]);

      let tx_to_sign =
        TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key).unwrap();
      assert_eq!(tx_to_sign.payments, [(TestAddress(0), 80)]);
      assert!(tx_to_sign.change);

      let tx_to_sign = TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key);
      assert!(tx_to_sign.is_none());

      let eventualities = scheduler
        .update(
          &mut txn,
          &TestBlock,
          &[(key, LifetimeStage::Active)],
          SchedulerUpdate::new(outputs_after_fulfill.clone(), vec![], vec![]),
        )
        .await
        .unwrap();
      assert_eq!(eventualities.len(), 1);
      let key_eventualities = &eventualities[key.to_bytes().as_ref()];
      assert_eq!(key_eventualities.len(), 0);

      let outputs_after_update = Db::<TestFeed>::outputs(&txn, key, ExternalCoin::Monero).unwrap();
      assert_eq!(outputs_after_update, outputs_after_fulfill);

      let queued_payments =
        Db::<TestFeed>::queued_payments(&txn, key, ExternalCoin::Monero).unwrap();
      assert!(queued_payments.is_empty());

      let tx_to_sign = TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key);
      assert!(tx_to_sign.is_none());

      let operating_costs = Db::<TestFeed>::operating_costs(&txn, ExternalCoin::Monero);
      assert_eq!(operating_costs, Amount(0));
    }

    #[tokio::test]
    async fn spent_branch_outputs_not_stored_after_confirmed() {
      let mut db = MemDb::new();
      let mut txn = db.txn();
      let key = Ed25519::generator();

      Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, key);
      let initial_outputs = chaining_test_outputs(OutputType::External, key, &[2000]);
      Db::<TestFeed>::set_outputs(&mut txn, key, ExternalCoin::Monero, &initial_outputs);

      let predicted_outputs = Arc::new(Mutex::new(vec![]));
      let scheduler =
        Scheduler::new(ChainingTestPlanner { predicted_outputs: predicted_outputs.clone() });
      let eventualities = scheduler
        .fulfill(&mut txn, &TestBlock, &[(key, LifetimeStage::Active)], payments(4))
        .await
        .unwrap();
      let key_eventualities = &eventualities[key.to_bytes().as_ref()];
      assert_eq!(key_eventualities.len(), 3);

      assert_eq!(
        without_id(&predicted_outputs.lock().unwrap()),
        vec![
          (OutputType::Branch, key, 587),
          (OutputType::Branch, key, 388),
          (OutputType::Change, key, 1000),
        ],
      );

      let outputs = Db::<TestFeed>::outputs(&txn, key, ExternalCoin::Monero).unwrap();
      assert_eq!(outputs, vec![find_output_by_amount(&predicted_outputs, 1000)]);

      let tx_to_sign =
        TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key).unwrap();
      assert_eq!(
        tx_to_sign.payments,
        vec![(TestAddress(u32::MAX), 587), (TestAddress(u32::MAX), 388)]
      );
      assert!(tx_to_sign.change);

      let tx_to_sign =
        TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key).unwrap();
      assert_eq!(
        tx_to_sign.payments,
        vec![(TestAddress(2), 287), (TestAddress(1), 188), (TestAddress(0), 87)]
      );
      assert!(!tx_to_sign.change);

      let tx_to_sign =
        TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key).unwrap();
      assert_eq!(tx_to_sign.payments, vec![(TestAddress(3), 373)]);
      assert!(!tx_to_sign.change);

      let tx_to_sign = TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key);
      assert!(tx_to_sign.is_none());

      let eventualities = scheduler
        .update(
          &mut txn,
          &TestBlock,
          &[(key, LifetimeStage::Active)],
          SchedulerUpdate::new(
            vec![
              find_output_by_amount(&predicted_outputs, 587),
              find_output_by_amount(&predicted_outputs, 388),
            ],
            vec![],
            vec![],
          ),
        )
        .await
        .unwrap();
      assert_eq!(eventualities.len(), 1);
      let key_eventualities = &eventualities[key.to_bytes().as_ref()];
      assert_eq!(key_eventualities.len(), 0);

      let outputs = Db::<TestFeed>::outputs(&txn, key, ExternalCoin::Monero).unwrap();
      assert_eq!(outputs, vec![find_output_by_amount(&predicted_outputs, 1000)]);

      let tx_to_sign = TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key);
      assert!(tx_to_sign.is_none());

      let queued_payments =
        Db::<TestFeed>::queued_payments(&txn, key, ExternalCoin::Monero).unwrap();
      assert!(queued_payments.is_empty());

      let operating_costs = Db::<TestFeed>::operating_costs(&txn, ExternalCoin::Monero);
      assert_eq!(operating_costs, Amount(0));
    }

    #[tokio::test]
    async fn dropped_branch_output_stored_after_confirmed() {
      let mut db = MemDb::new();
      let mut txn = db.txn();
      let key = Ed25519::generator();

      Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, key);
      let initial_outputs = chaining_test_outputs(OutputType::External, key, &[2000]);
      Db::<TestFeed>::set_outputs(&mut txn, key, ExternalCoin::Monero, &initial_outputs);

      let predicted_outputs = Arc::new(Mutex::new(vec![]));
      let scheduler =
        Scheduler::new(ChainingTestPlanner { predicted_outputs: predicted_outputs.clone() });
      let eventualities = scheduler
        .fulfill(
          &mut txn,
          &TestBlock,
          &[(key, LifetimeStage::Active)],
          vec![payment(0, 100), payment(1, 200), payment(2, 300), payment(3, 30)],
        )
        .await
        .unwrap();
      let key_eventualities = &eventualities[key.to_bytes().as_ref()];
      assert_eq!(key_eventualities.len(), 2);

      assert_eq!(
        without_id(&predicted_outputs.lock().unwrap()),
        vec![
          (OutputType::Branch, key, 587),
          (OutputType::Branch, key, 18),
          (OutputType::Change, key, 1370),
        ],
      );

      let outputs = Db::<TestFeed>::outputs(&txn, key, ExternalCoin::Monero).unwrap();
      assert_eq!(outputs, vec![find_output_by_amount(&predicted_outputs, 1370)]);

      let tx_to_sign =
        TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key).unwrap();
      assert_eq!(
        tx_to_sign.payments,
        vec![(TestAddress(u32::MAX), 587), (TestAddress(u32::MAX), 18)]
      );
      assert!(tx_to_sign.change);

      let tx_to_sign =
        TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key).unwrap();
      assert_eq!(
        tx_to_sign.payments,
        vec![(TestAddress(2), 287), (TestAddress(1), 188), (TestAddress(0), 87)]
      );
      assert!(!tx_to_sign.change);

      let tx_to_sign = TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key);
      assert!(tx_to_sign.is_none());

      let eventualities = scheduler
        .update(
          &mut txn,
          &TestBlock,
          &[(key, LifetimeStage::Active)],
          SchedulerUpdate::new(vec![find_output_by_amount(&predicted_outputs, 18)], vec![], vec![]),
        )
        .await
        .unwrap();
      assert_eq!(eventualities.len(), 1);
      let key_eventualities = &eventualities[key.to_bytes().as_ref()];
      assert_eq!(key_eventualities.len(), 0);

      let outputs = Db::<TestFeed>::outputs(&txn, key, ExternalCoin::Monero).unwrap();
      assert_eq!(
        outputs,
        vec![
          find_output_by_amount(&predicted_outputs, 1370),
          find_output_by_amount(&predicted_outputs, 18)
        ]
      );

      let tx_to_sign = TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key);
      assert!(tx_to_sign.is_none());

      let queued_payments =
        Db::<TestFeed>::queued_payments(&txn, key, ExternalCoin::Monero).unwrap();
      assert!(queued_payments.is_empty());

      let operating_costs = Db::<TestFeed>::operating_costs(&txn, ExternalCoin::Monero);
      assert_eq!(operating_costs, Amount(0));
    }

    #[tokio::test]
    async fn deposit_stores_output() {
      let mut db = MemDb::new();
      let mut txn = db.txn();
      let key = Ed25519::generator();

      Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, key);

      let scheduler = Scheduler::new(ChainingTestPlanner::default());

      let update_outputs = chaining_test_outputs(OutputType::External, key, &[1000]);
      let eventualities = scheduler
        .update(
          &mut txn,
          &TestBlock,
          &[(key, LifetimeStage::Active)],
          SchedulerUpdate::new(update_outputs.clone(), vec![], vec![]),
        )
        .await
        .unwrap();
      assert_eq!(eventualities.len(), 1);
      let key_eventualities = &eventualities[key.to_bytes().as_ref()];
      assert_eq!(key_eventualities.len(), 0);

      let outputs = Db::<TestFeed>::outputs(&txn, key, ExternalCoin::Monero).unwrap();
      assert_eq!(outputs, update_outputs);

      let tx_to_sign = TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key);
      assert!(tx_to_sign.is_none());

      let queued_payments =
        Db::<TestFeed>::queued_payments(&txn, key, ExternalCoin::Monero).unwrap();
      assert!(queued_payments.is_empty());

      let operating_costs = Db::<TestFeed>::operating_costs(&txn, ExternalCoin::Monero);
      assert_eq!(operating_costs, Amount(0));
    }

    #[tokio::test]
    async fn new_key_queued_payments_paid_when_forwarded_outputs_arrive() {
      for stage in [LifetimeStage::Forwarding, LifetimeStage::Finishing] {
        let mut db = MemDb::new();
        let mut txn = db.txn();
        let old_key = Ed25519::generator();
        let new_key = Ed25519::generator() + Ed25519::generator();

        Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, old_key);
        Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, new_key);

        Db::<TestFeed>::set_queued_payments(
          &mut txn,
          new_key,
          ExternalCoin::Monero,
          &[payment(0, 500)],
        );

        let scheduler = Scheduler::new(ChainingTestPlanner::default());
        let eventualities = scheduler
          .update(
            &mut txn,
            &TestBlock,
            &[(old_key, stage), (new_key, LifetimeStage::Active)],
            SchedulerUpdate::new(
              chaining_test_outputs(OutputType::Forwarded, new_key, &[1000]),
              vec![],
              vec![],
            ),
          )
          .await
          .unwrap();
        assert_eq!(eventualities.len(), 2, "{stage:?}");

        let old_key_eventualities = eventualities
          .get(old_key.to_bytes().as_ref())
          .unwrap_or_else(|| panic!("no entry found for key: {stage:?}"));
        assert_eq!(old_key_eventualities.len(), 0, "{stage:?}");

        let new_key_eventualities = eventualities
          .get(new_key.to_bytes().as_ref())
          .unwrap_or_else(|| panic!("no entry found for key: {stage:?}"));
        assert_eq!(new_key_eventualities.len(), 1, "{stage:?}");

        let old_key_outputs = Db::<TestFeed>::outputs(&txn, old_key, ExternalCoin::Monero).unwrap();
        assert_eq!(old_key_outputs, [], "{stage:?}");
        let new_key_outputs = Db::<TestFeed>::outputs(&txn, new_key, ExternalCoin::Monero).unwrap();
        assert_eq!(without_id(&new_key_outputs), [(OutputType::Change, new_key, 500)], "{stage:?}");

        let old_key_queued_payments =
          Db::<TestFeed>::queued_payments(&txn, old_key, ExternalCoin::Monero).unwrap();
        assert!(old_key_queued_payments.is_empty(), "{stage:?}");

        let new_key_queued_payments =
          Db::<TestFeed>::queued_payments(&txn, new_key, ExternalCoin::Monero).unwrap();
        assert!(new_key_queued_payments.is_empty(), "{stage:?}");

        let old_key_tx_to_sign =
          TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &old_key);
        assert!(old_key_tx_to_sign.is_none(), "{stage:?}");

        let new_key_tx_to_sign =
          TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &new_key).unwrap();
        assert_eq!(new_key_tx_to_sign.payments, [(TestAddress(0), 480)], "{stage:?}");
        assert!(new_key_tx_to_sign.change, "{stage:?}");

        let new_key_tx_to_sign =
          TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &new_key);
        assert!(new_key_tx_to_sign.is_none(), "{stage:?}");

        let operating_costs = Db::<TestFeed>::operating_costs(&txn, ExternalCoin::Monero);
        assert_eq!(operating_costs, Amount(0), "{stage:?}");
      }
    }

    #[tokio::test]
    async fn late_retiring_key_output_moves_to_new_key() {
      for stage in [LifetimeStage::Forwarding, LifetimeStage::Finishing] {
        let mut db = MemDb::new();
        let mut txn = db.txn();
        let old_key = Ed25519::generator();
        let new_key = Ed25519::generator() + Ed25519::generator();

        Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, old_key);
        Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, new_key);

        let initial_old_key_update = chaining_test_outputs(OutputType::Change, old_key, &[1000]);
        let initial_new_key_update = chaining_test_outputs(OutputType::Change, new_key, &[500]);

        let scheduler = Scheduler::new(ChainingTestPlanner::default());
        let eventualities = scheduler
          .update(
            &mut txn,
            &TestBlock,
            &[(old_key, stage), (new_key, LifetimeStage::Active)],
            SchedulerUpdate::new(
              [initial_old_key_update.clone(), initial_new_key_update.clone()].concat(),
              vec![],
              vec![],
            ),
          )
          .await
          .unwrap();
        assert_eq!(eventualities.len(), 2, "{stage:?}");

        let old_key_eventualities = eventualities
          .get(old_key.to_bytes().as_ref())
          .unwrap_or_else(|| panic!("no entry found for key: {stage:?}"));
        assert_eq!(old_key_eventualities.len(), 1, "{stage:?}");

        let new_key_eventualities = eventualities
          .get(new_key.to_bytes().as_ref())
          .unwrap_or_else(|| panic!("no entry found for key: {stage:?}"));
        assert_eq!(new_key_eventualities.len(), 0, "{stage:?}");

        let old_key_outputs = Db::<TestFeed>::outputs(&txn, old_key, ExternalCoin::Monero).unwrap();
        assert_eq!(old_key_outputs, [], "{stage:?}");
        let new_key_outputs = Db::<TestFeed>::outputs(&txn, new_key, ExternalCoin::Monero).unwrap();
        assert_eq!(new_key_outputs, initial_new_key_update, "{stage:?}");

        let old_key_queued_payments =
          Db::<TestFeed>::queued_payments(&txn, old_key, ExternalCoin::Monero).unwrap();
        assert!(old_key_queued_payments.is_empty(), "{stage:?}");

        let new_key_queued_payments =
          Db::<TestFeed>::queued_payments(&txn, new_key, ExternalCoin::Monero).unwrap();
        assert!(new_key_queued_payments.is_empty(), "{stage:?}");

        let old_key_tx_to_sign =
          TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &old_key).unwrap();
        assert_eq!(old_key_tx_to_sign.payments, [], "{stage:?}");
        assert!(old_key_tx_to_sign.change, "{stage:?}");

        let old_key_tx_to_sign =
          TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &old_key);
        assert!(old_key_tx_to_sign.is_none(), "{stage:?}");

        let new_key_tx_to_sign =
          TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &new_key);
        assert!(new_key_tx_to_sign.is_none(), "{stage:?}");

        let operating_costs = Db::<TestFeed>::operating_costs(&txn, ExternalCoin::Monero);
        assert_eq!(operating_costs, Amount(15), "{stage:?}");

        let update_outputs = chaining_test_outputs(OutputType::Change, new_key, &[985]);

        let eventualities = scheduler
          .update(
            &mut txn,
            &TestBlock,
            &[(old_key, stage), (new_key, LifetimeStage::Active)],
            SchedulerUpdate::new(update_outputs.clone(), vec![], vec![]),
          )
          .await
          .unwrap();
        assert_eq!(eventualities.len(), 2, "{stage:?}");

        let old_key_eventualities = eventualities
          .get(old_key.to_bytes().as_ref())
          .unwrap_or_else(|| panic!("no entry found for key: {stage:?}"));
        assert_eq!(old_key_eventualities.len(), 0, "{stage:?}");

        let new_key_eventualities = eventualities
          .get(new_key.to_bytes().as_ref())
          .unwrap_or_else(|| panic!("no entry found for key: {stage:?}"));
        assert_eq!(new_key_eventualities.len(), 0, "{stage:?}");

        let old_key_outputs = Db::<TestFeed>::outputs(&txn, old_key, ExternalCoin::Monero).unwrap();
        assert_eq!(old_key_outputs, [], "{stage:?}");
        let new_key_outputs = Db::<TestFeed>::outputs(&txn, new_key, ExternalCoin::Monero).unwrap();
        assert_eq!(
          new_key_outputs,
          [initial_new_key_update.clone(), update_outputs].concat(),
          "{stage:?}"
        );

        let old_key_queued_payments =
          Db::<TestFeed>::queued_payments(&txn, old_key, ExternalCoin::Monero).unwrap();
        assert!(old_key_queued_payments.is_empty(), "{stage:?}");

        let new_key_queued_payments =
          Db::<TestFeed>::queued_payments(&txn, new_key, ExternalCoin::Monero).unwrap();
        assert!(new_key_queued_payments.is_empty(), "{stage:?}");

        let old_key_tx_to_sign =
          TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &old_key);
        assert!(old_key_tx_to_sign.is_none(), "{stage:?}");

        let new_key_tx_to_sign =
          TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &new_key);
        assert!(new_key_tx_to_sign.is_none(), "{stage:?}");

        let operating_costs = Db::<TestFeed>::operating_costs(&txn, ExternalCoin::Monero);
        assert_eq!(operating_costs, Amount(15), "{stage:?}");
      }
    }

    #[tokio::test]
    async fn late_retiring_key_output_too_small_to_move_to_new_key() {
      for stage in [LifetimeStage::Forwarding, LifetimeStage::Finishing] {
        let mut db = MemDb::new();
        let mut txn = db.txn();
        let old_key = Ed25519::generator();
        let new_key = Ed25519::generator() + Ed25519::generator();

        Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, old_key);
        Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, new_key);

        let initial_new_key_outputs = chaining_test_outputs(OutputType::External, new_key, &[500]);

        Db::<TestFeed>::set_outputs(
          &mut txn,
          new_key,
          ExternalCoin::Monero,
          &initial_new_key_outputs,
        );

        let scheduler = Scheduler::new(ChainingTestPlanner::default());
        let eventualities = scheduler
          .update(
            &mut txn,
            &TestBlock,
            &[(old_key, stage), (new_key, LifetimeStage::Active)],
            SchedulerUpdate::new(
              chaining_test_outputs(OutputType::Change, old_key, &[10]),
              vec![],
              vec![],
            ),
          )
          .await
          .unwrap();
        assert_eq!(eventualities.len(), 2, "{stage:?}");

        let old_key_eventualities = eventualities
          .get(old_key.to_bytes().as_ref())
          .unwrap_or_else(|| panic!("no entry found for key: {stage:?}"));
        assert_eq!(old_key_eventualities.len(), 0, "{stage:?}");

        let new_key_eventualities = eventualities
          .get(new_key.to_bytes().as_ref())
          .unwrap_or_else(|| panic!("no entry found for key: {stage:?}"));
        assert_eq!(new_key_eventualities.len(), 0, "{stage:?}");

        let old_key_outputs = Db::<TestFeed>::outputs(&txn, old_key, ExternalCoin::Monero).unwrap();
        assert_eq!(old_key_outputs, [], "{stage:?}");
        let new_key_outputs = Db::<TestFeed>::outputs(&txn, new_key, ExternalCoin::Monero).unwrap();
        assert_eq!(new_key_outputs, initial_new_key_outputs, "{stage:?}");

        let old_key_queued_payments =
          Db::<TestFeed>::queued_payments(&txn, old_key, ExternalCoin::Monero).unwrap();
        assert!(old_key_queued_payments.is_empty(), "{stage:?}");

        let new_key_queued_payments =
          Db::<TestFeed>::queued_payments(&txn, new_key, ExternalCoin::Monero).unwrap();
        assert!(new_key_queued_payments.is_empty(), "{stage:?}");

        let old_key_tx_to_sign =
          TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &old_key);
        assert!(old_key_tx_to_sign.is_none(), "{stage:?}");

        let new_key_tx_to_sign =
          TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &new_key);
        assert!(new_key_tx_to_sign.is_none(), "{stage:?}");

        let operating_costs = Db::<TestFeed>::operating_costs(&txn, ExternalCoin::Monero);
        assert_eq!(operating_costs, Amount(10), "{stage:?}");
      }
    }

    #[tokio::test]
    async fn outputs_over_max_inputs_get_aggregated() {
      let mut db = MemDb::new();
      let mut txn = db.txn();
      let key = Ed25519::generator();

      Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, key);

      let predicted_outputs = Arc::new(Mutex::new(vec![]));
      let scheduler =
        Scheduler::new(ChainingTestPlanner { predicted_outputs: predicted_outputs.clone() });
      let update_outputs = chaining_test_outputs(OutputType::External, key, &[100, 200, 300, 400]);
      let eventualities = scheduler
        .update(
          &mut txn,
          &TestBlock,
          &[(key, LifetimeStage::Active)],
          SchedulerUpdate::new(update_outputs.clone(), vec![], vec![]),
        )
        .await
        .unwrap();
      assert_eq!(eventualities.len(), 1);
      let key_eventualities = &eventualities[key.to_bytes().as_ref()];
      assert_eq!(key_eventualities.len(), 1);

      assert_eq!(without_id(&predicted_outputs.lock().unwrap()), [(OutputType::Change, key, 585)]);

      let outputs = Db::<TestFeed>::outputs(&txn, key, ExternalCoin::Monero).unwrap();
      assert_eq!(
        outputs,
        [update_outputs[3].clone(), find_output_by_amount(&predicted_outputs, 585)]
      );

      let tx_to_sign =
        TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key).unwrap();
      assert_eq!(tx_to_sign.payments, []);
      assert!(tx_to_sign.change);

      let tx_to_sign = TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key);
      assert!(tx_to_sign.is_none());

      let queued_payments =
        Db::<TestFeed>::queued_payments(&txn, key, ExternalCoin::Monero).unwrap();
      assert!(queued_payments.is_empty());

      let operating_costs = Db::<TestFeed>::operating_costs(&txn, ExternalCoin::Monero);
      assert_eq!(operating_costs, Amount(15));
    }

    #[tokio::test]
    async fn outputs_for_multiple_keys_accumulate_separately() {
      let mut db = MemDb::new();
      let mut txn = db.txn();
      let old_key = Ed25519::generator();
      let new_key = old_key + old_key;

      Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, old_key);
      Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, new_key);

      let initial_old_key_outputs = chaining_test_outputs(OutputType::External, old_key, &[100]);

      Db::<TestFeed>::set_outputs(
        &mut txn,
        old_key,
        ExternalCoin::Monero,
        &initial_old_key_outputs,
      );

      let initial_new_key_outputs = chaining_test_outputs(OutputType::External, new_key, &[500]);

      Db::<TestFeed>::set_outputs(
        &mut txn,
        new_key,
        ExternalCoin::Monero,
        &initial_new_key_outputs,
      );

      let scheduler = Scheduler::new(ChainingTestPlanner::default());

      let update_outputs = vec![
        chaining_test_output(OutputType::External, old_key, 200),
        chaining_test_output(OutputType::External, new_key, 600),
        chaining_test_output(OutputType::External, old_key, 300),
      ];

      let eventualities = scheduler
        .update(
          &mut txn,
          &TestBlock,
          &[(old_key, LifetimeStage::UsingNewForChange), (new_key, LifetimeStage::Active)],
          SchedulerUpdate::new(update_outputs.clone(), vec![], vec![]),
        )
        .await
        .unwrap();

      assert_eq!(eventualities.len(), 2);
      let old_key_eventualities = &eventualities[old_key.to_bytes().as_ref()];
      assert_eq!(old_key_eventualities.len(), 0);
      let new_key_eventualities = &eventualities[new_key.to_bytes().as_ref()];
      assert_eq!(new_key_eventualities.len(), 0);

      let old_key_tx = TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &old_key);
      assert!(old_key_tx.is_none());
      let new_key_tx = TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &new_key);
      assert!(new_key_tx.is_none());

      let old_key_outputs = Db::<TestFeed>::outputs(&txn, old_key, ExternalCoin::Monero).unwrap();
      assert_eq!(
        old_key_outputs,
        [initial_old_key_outputs[0].clone(), update_outputs[0].clone(), update_outputs[2].clone()]
      );
      let new_key_outputs = Db::<TestFeed>::outputs(&txn, new_key, ExternalCoin::Monero).unwrap();
      assert_eq!(new_key_outputs, [initial_new_key_outputs[0].clone(), update_outputs[1].clone()]);

      let operating_costs = Db::<TestFeed>::operating_costs(&txn, ExternalCoin::Monero);
      assert_eq!(operating_costs, Amount(0));
    }

    #[tokio::test]
    async fn forward_pays_new_key() {
      let mut db = MemDb::new();
      let mut txn = db.txn();
      let old_key = Ed25519::generator();
      let new_key = old_key + old_key;

      Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, old_key);
      Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, new_key);

      let scheduler = Scheduler::new(ChainingTestPlanner::default());

      let eventualities = scheduler
        .update(
          &mut txn,
          &TestBlock,
          &[(old_key, LifetimeStage::Forwarding), (new_key, LifetimeStage::Active)],
          SchedulerUpdate::new(
            vec![],
            chaining_test_outputs(OutputType::External, old_key, &[25]),
            vec![],
          ),
        )
        .await
        .unwrap();

      assert_eq!(eventualities.len(), 2);
      let old_key_eventualities = &eventualities[old_key.to_bytes().as_ref()];
      assert_eq!(old_key_eventualities.len(), 1);
      let new_key_eventualities = &eventualities[new_key.to_bytes().as_ref()];
      assert_eq!(new_key_eventualities.len(), 0);

      let old_key_tx =
        TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &old_key).unwrap();
      assert_eq!(old_key_tx.payments, [(ChainingTestPlanner::forwarding_address(new_key), 10)]);
      assert!(!old_key_tx.change);
      let old_key_tx = TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &old_key);
      assert!(old_key_tx.is_none());
      let new_key_tx = TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &new_key);
      assert!(new_key_tx.is_none());

      let old_key_outputs = Db::<TestFeed>::outputs(&txn, old_key, ExternalCoin::Monero).unwrap();
      assert_eq!(old_key_outputs, []);
      let new_key_outputs = Db::<TestFeed>::outputs(&txn, new_key, ExternalCoin::Monero).unwrap();
      assert_eq!(new_key_outputs, []);

      let operating_costs = Db::<TestFeed>::operating_costs(&txn, ExternalCoin::Monero);
      assert_eq!(operating_costs, Amount(0));
    }

    #[tokio::test]
    async fn forward_too_small_is_dropped() {
      let mut db = MemDb::new();
      let mut txn = db.txn();
      let old_key = Ed25519::generator();
      let new_key = old_key + old_key;

      Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, old_key);
      Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, new_key);

      let scheduler = Scheduler::new(ChainingTestPlanner::default());

      let eventualities = scheduler
        .update(
          &mut txn,
          &TestBlock,
          &[(old_key, LifetimeStage::Forwarding), (new_key, LifetimeStage::Active)],
          SchedulerUpdate::new(
            vec![],
            chaining_test_outputs(OutputType::External, old_key, &[24]),
            vec![],
          ),
        )
        .await
        .unwrap();

      assert_eq!(eventualities.len(), 2);
      let old_key_eventualities = &eventualities[old_key.to_bytes().as_ref()];
      assert_eq!(old_key_eventualities.len(), 0);
      let new_key_eventualities = &eventualities[new_key.to_bytes().as_ref()];
      assert_eq!(new_key_eventualities.len(), 0);

      let old_key_tx = TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &old_key);
      assert!(old_key_tx.is_none());
      let new_key_tx = TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &new_key);
      assert!(new_key_tx.is_none());

      let old_key_outputs = Db::<TestFeed>::outputs(&txn, old_key, ExternalCoin::Monero).unwrap();
      assert_eq!(old_key_outputs, []);
      let new_key_outputs = Db::<TestFeed>::outputs(&txn, new_key, ExternalCoin::Monero).unwrap();
      assert_eq!(new_key_outputs, []);

      let operating_costs = Db::<TestFeed>::operating_costs(&txn, ExternalCoin::Monero);
      assert_eq!(operating_costs, Amount(0));
    }

    #[tokio::test]
    async fn return_is_paid_back_to_sender() {
      let mut db = MemDb::new();
      let mut txn = db.txn();
      let key = Ed25519::generator();

      Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, key);

      let scheduler = Scheduler::new(ChainingTestPlanner::default());

      let eventualities = scheduler
        .update(
          &mut txn,
          &TestBlock,
          &[(key, LifetimeStage::Active)],
          SchedulerUpdate::new(
            vec![],
            vec![],
            vec![Return::new(TestAddress(0), chaining_test_output(OutputType::External, key, 25))],
          ),
        )
        .await
        .unwrap();

      assert_eq!(eventualities.len(), 1);
      let key_eventualities = &eventualities[key.to_bytes().as_ref()];
      assert_eq!(key_eventualities.len(), 1);

      let tx = TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key).unwrap();
      assert_eq!(tx.payments, [(TestAddress(0), 10)]);
      assert!(!tx.change);

      let tx = TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key);
      assert!(tx.is_none());

      let outputs = Db::<TestFeed>::outputs(&txn, key, ExternalCoin::Monero).unwrap();
      assert_eq!(outputs, []);

      let operating_costs = Db::<TestFeed>::operating_costs(&txn, ExternalCoin::Monero);
      assert_eq!(operating_costs, Amount(0));
    }

    #[tokio::test]
    async fn return_too_small_to_pay_fee_is_dropped() {
      let mut db = MemDb::new();
      let mut txn = db.txn();
      let key = Ed25519::generator();

      Scheduler::<TestFeed, ChainingTestPlanner>::activate_key(&mut txn, key);

      let scheduler = Scheduler::new(ChainingTestPlanner::default());

      let eventualities = scheduler
        .update(
          &mut txn,
          &TestBlock,
          &[(key, LifetimeStage::Active)],
          SchedulerUpdate::new(
            vec![],
            vec![],
            vec![Return::new(TestAddress(0), chaining_test_output(OutputType::External, key, 24))],
          ),
        )
        .await
        .unwrap();

      assert_eq!(eventualities.len(), 1);
      let key_eventualities = &eventualities[key.to_bytes().as_ref()];
      assert_eq!(key_eventualities.len(), 0);

      let tx = TransactionsToSign::<TestSignableTransaction>::try_recv(&mut txn, &key);
      assert!(tx.is_none());

      let outputs = Db::<TestFeed>::outputs(&txn, key, ExternalCoin::Monero).unwrap();
      assert_eq!(outputs, []);

      let operating_costs = Db::<TestFeed>::operating_costs(&txn, ExternalCoin::Monero);
      assert_eq!(operating_costs, Amount(0));
    }
  }
}
