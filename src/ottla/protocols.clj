(ns ottla.protocols
  "Protocols shared by ottla's long-running components: consumers, their
  workers, and listeners.")

(defprotocol IShutdown
  (graceful-shutdown [x]
    "Stop accepting new work. Work in progress runs to completion.")
  (shutdown-await [x await-time-ms]
    "Shut down gracefully, wait up to `await-time-ms` for work in progress
    to finish (interrupting it after that), then release resources."))

(defprotocol IStatus
  (status [x]
    "A map with `:state`: `:running`, `:shutdown` (stopping), or
    `:terminated` (stopped). The other keys depend on the component:
      - consumers and workers: `:topic`, `:group`, `:record-count`, and
        `:last-processed-at`
      - listeners: `:connected?`, `:channels` (the set of channels it's
        LISTENing on), and `:reconnects` (reconnect attempts so far)"))
