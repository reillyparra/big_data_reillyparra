import heapq
import itertools


class Account:
    """Represents a bank account"""

    VALID_TIERS = {"standard", "gold", "premium"}

    def __init__(self, account_id, owner_name, balance=0.0, tier="standard"):
        if tier not in self.VALID_TIERS:
            raise ValueError(
                "Tier must be 'standard', 'gold', or 'premium'"
            )

        self.account_id = account_id
        self.owner_name = owner_name
        self.balance = balance
        self.tier = tier

    def deposit(self, amount):
        """Deposit money into the account """
        if amount <= 0:
            raise ValueError("Deposit amount must be greater than 0")

        self.balance += amount

    def withdraw(self, amount):
        """ Withdraw money from the account"""
        if amount <= 0:
            raise ValueError("Withdrawal amount must be greater than 0")

        if amount > self.balance:
            raise ValueError("Insufficient funds")

        self.balance -= amount

    def __repr__(self):
        return (
            f"Account(id={self.account_id}, "
            f"owner={self.owner_name}, "
            f"balance={self.balance:.2f}, "
            f"tier={self.tier})"
        )


class BankAccountManager:
    """ Manages accounts and priority-based transactions  """

    TIER_PRIORITY = {
        "premium": 0,
        "gold": 1,
        "standard": 2,
    }

    def __init__(self):
        self.accounts = {}
        self.pending_transactions = []
        self.counter = itertools.count()

    def add_account(
        self,
        account_id,
        owner_name,
        initial_balance=0.0,
        tier="standard",
    ):
        """Create and store a new bank account """
        if account_id in self.accounts:
            raise ValueError("Account already exists")

        account = Account(
            account_id,
            owner_name,
            initial_balance,
            tier,
        )

        self.accounts[account_id] = account

    def queue_transaction(self, account_id, amount, kind):
        """ Add a transaction to the priority queue."""
        if account_id not in self.accounts:
            raise ValueError("Account does not exist")

        if kind not in {"deposit", "withdraw"}:
            raise ValueError(
                "Transaction kind must be 'deposit' or 'withdraw'"
            )

        tier = self.accounts[account_id].tier
        tier_priority = self.TIER_PRIORITY[tier]
        order = next(self.counter)

        transaction = (
            tier_priority,
            -amount,
            order,
            account_id,
            amount,
            kind,
        )

        heapq.heappush(
            self.pending_transactions,
            transaction,
        )

    def process_next(self):
        """ Process the highest-priority pending transaction """
        if not self.pending_transactions:
            return None

        (
            _,
            _,
            _,
            account_id,
            amount,
            kind,
        ) = heapq.heappop(self.pending_transactions)

        account = self.accounts[account_id]

        try:
            if kind == "deposit":
                account.deposit(amount)
            else:
                account.withdraw(amount)

            status = "PROCESSED"

        except ValueError:
            status = "REJECTED"

        return (
            account_id,
            kind,
            amount,
            status,
        )

    def process_all(self):
        """Process all pending transactions"""
        results = []

        while self.pending_transactions:
            results.append(self.process_next())

        return results

    def get_balance(self, account_id):
        """Return the current balance of an account."""
        if account_id not in self.accounts:
            raise ValueError("Account does not exist")

        return self.accounts[account_id].balance

    def top_n_balances(self, n):
        """Return the n accounts with the highest balances."""
        return heapq.nlargest(
            n,
            self.accounts.values(),
            key=lambda account: account.balance,
        )