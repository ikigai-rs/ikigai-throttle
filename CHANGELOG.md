# Changelog

## 0.6.3 (unreleased)

- When Retry gives up behind an open circuit, the message names the last
  underlying failure and its class before the circuit-open refusal. The error
  type, class, attempt count, and elapsed time are unchanged (ledger #4573).
