(ns ottla.worker
  "A worker fetches and handles one consumer group's records, a batch at a
  time, on a thread of its own. It knows nothing about where wake-ups come
  from: a consumer wakes it from a listener's notifications and from a
  poll schedule.

  Wake-ups coalesce: at most one is queued behind the batch in progress,
  and a newer one replaces it. A batch that comes back full queues another
  fetch straight away, since there are likely more records; in `:manual`
  commit mode, only if the handler committed some of it.

  Only one worker per group is active at a time. Each worker keeps a
  connection of its own (an `ottla.connection`, which it replaces if it
  breaks), and fetches only while that connection's session holds the
  group's advisory lock (see
  `ottla.postgresql/try-lock-subscription`). The other workers in the group
  are standbys: on each wake-up they try the lock, and the first to get it
  once the active worker's session ends takes over. Since the lock and the
  fetches share a session, a worker that loses its connection loses the
  lock along with it, and can't fetch without it."
  (:require [ottla.connection :as conn]
            [ottla.postgresql :as postgres]
            [ottla.protocols :as p]
            [ottla.threads :as threads]
            [clojure.tools.logging :as log]
            [pg.core :as pg])
  (:import [java.io Closeable]
           [java.time Instant]
           [java.util.concurrent
            ArrayBlockingQueue
            ExecutorService
            Executors
            ThreadPoolExecutor
            ThreadPoolExecutor$DiscardOldestPolicy
            TimeUnit]))

(set! *warn-on-reflection* true)

(defprotocol IWorker
  (wake! [worker max-eid]
    "Queue a fetch of records up to `max-eid` (nil for no upper bound).
    Does nothing once the worker is shut down."))

;; A worker also implements `ottla.protocols/IShutdown`: graceful shutdown
;; stops accepting wake-ups, and `shutdown-await` closes the worker's
;; connection, and with it the group's lock, once the batch in progress
;; finishes. And `ottla.protocols/IStatus`.

(defn default-exception-handler
  [^Exception e]
  (log/error e "Uncaught exception in consumer handler"))

(defmacro with-commit-mode [[conn commit-mode] & body]
  `(if (= :tx-wrap ~commit-mode)
     (pg/with-transaction [~conn ~conn]
       ~@body)
     (do ~@body)))

(defn- fetch-and-handle
  "Fetch a batch and run `handler` on it. Returns whether to attempt to
  fetch more: whether to fetch again straight away, because the batch
  came back full and the group's cursor moved past its start. The
  cursor always moves in `:auto` and `:tx-wrap`; in `:manual` it moves
  only if the handler committed, and fetching again otherwise would
  return the same batch."
  [{:keys [conn] :as config} {:keys [commit-mode limit] :as selection} handler stats]
  (pg/with-connection
    [conn conn]
    (let [records (with-commit-mode [conn commit-mode]
                    (let [config (assoc config :conn conn)
                          records (postgres/fetch-records* config selection)]
                      (when (seq records)
                        (handler config records))
                      records))
          n (count records)]
      (when (pos? n)
        (swap! stats (fn [s]
                       (-> s
                           (update :record-count + n)
                           (assoc :last-processed-at (Instant/now))))))
      (and (= limit n)
           (if (= :manual commit-mode)
             (let [cursor (postgres/fetch-cursor (assoc config :conn conn) selection)]
               (and cursor (<= (:eid (first records)) cursor)))
             true)))))

;;; The group's lock

;; `lock` holds the subscription's sid while the worker's current
;; connection holds the group's lock, and nil otherwise. It's reset
;; whenever that connection is dropped, since the lock goes with it.

(defn- active-conn!
  "Make sure the worker has a connection, and try to take its group's lock
  if it doesn't hold it already. Returns the connection if the worker holds
  the lock, or nil if it's a standby, waiting to reconnect, or closed."
  [config connection lock selection]
  (when-let [c (conn/connection! connection)]
    (if @lock
      c
      (when-let [sid (postgres/try-lock-subscription (assoc config :conn c) selection)]
        (reset! lock sid)
        c))))

(deftype Worker [^ExecutorService executor
                 connection
                 lock
                 wake-fn
                 selection
                 stats
                 await-close-ms]
  IWorker
  (wake! [_ max-eid]
    (wake-fn max-eid))

  p/IShutdown
  (graceful-shutdown [_]
    (.shutdown executor))

  (shutdown-await [this await-time-ms]
    (p/graceful-shutdown this)
    (try
      (when-not (.awaitTermination executor await-time-ms TimeUnit/MILLISECONDS)
        (.shutdownNow executor))
      (catch InterruptedException _
        (.shutdownNow executor)
        (.interrupt (Thread/currentThread)))
      (finally
        ;; Closing the session releases the lock
        (.close ^Closeable connection)
        (reset! lock nil))))

  p/IStatus
  (status [_]
    (let [{:keys [connected?] :as conn-status} (p/status connection)]
      (merge {:state (cond
                       (.isTerminated executor) :terminated
                       (.isShutdown executor) :shutdown
                       :else :running)
              :topic (:topic selection)
              :group (:group selection)
              :active? (boolean (and connected? @lock))}
             conn-status
             @stats)))

  Closeable
  (close [this]
    (p/shutdown-await this await-close-ms)))

(defn- single-slot-executor
  "A single thread with room for one queued task; a newer task replaces
  the queued one. Tasks submitted after shutdown are dropped."
  ^ExecutorService [thread-name]
  (-> (ThreadPoolExecutor. 1 1 0 TimeUnit/MILLISECONDS
                           (ArrayBlockingQueue. 1)
                           (threads/thread-factory thread-name)
                           (ThreadPoolExecutor$DiscardOldestPolicy.))
      (Executors/unconfigurableExecutorService)))

(defn start-worker
  "Connect, ensure the subscription for `selection` exists, and start a
  worker that runs `handler` on its records whenever it's its group's
  active worker.

  The worker keeps a connection of its own, opened from the `:conn-map`
  option, or the config's `:conn-map` (never its `:conn`), for the group's
  lock and for fetching and handling. If the connection breaks, the worker
  reconnects on a later wake-up, no sooner than `:reconnect-ms` after,
  and comes back as a standby.

  Options are the consumer's fetch and handle options (`:deserialize-key`,
  `:deserialize-value`, `:xform`, `:max-records`, `:exception-handler`,
  `:await-close-ms`, `:conn-map`, `:reconnect-ms`), plus:
    - `:on-shutdown` (fn []) called after the worker shuts itself down
      because the exception handler returned `:ottla/shutdown`
    - `:thread-name` names the worker's thread"
  ^Worker
  [config
   {:keys [topic] :as basic-selection}
   handler
   {:keys [xform exception-handler await-close-ms max-records on-shutdown thread-name reconnect-ms]
    worker-conn-map :conn-map
    :or {await-close-ms 1000
         exception-handler default-exception-handler
         xform identity
         max-records 100
         reconnect-ms 2000
         on-shutdown (fn [])
         thread-name "ottla-worker"}
    :as opts}]
  (assert (string? topic) "topic is required")
  (let [connection (conn/reconnection-connection (or worker-conn-map (:conn-map config))
                                                 {:reconnect-ms reconnect-ms
                                                  :label (str "Consumer worker " thread-name)})
        ;; Connect now, so a consumer that can't connect fails to start
        config (assoc config :conn (conn/connection! connection))]
    (try
      (let [xf (comp (postgres/deserializer-xf config topic opts) xform)
            selection (assoc (postgres/normalize-selection basic-selection) :xf xf :limit max-records)
            _ (assert (contains? postgres/commit-modes (:commit-mode selection))
                      "unknown commit-mode")
            _ (postgres/ensure-subscription config selection)
            executor (single-slot-executor thread-name)
            lock (atom nil)
            stats (atom {:record-count 0
                         :last-processed-at nil})
            wake-fn (fn* wake-fn [max-eid]
                         (.execute executor
                                   (fn* []
                                        (try
                                          (when-let [c (active-conn! config connection lock selection)]
                                            (when (fetch-and-handle (assoc config :conn c)
                                                                    (assoc selection :max max-eid)
                                                                    handler
                                                                    stats)
                                              ;; Likely more records: fetch again straight away
                                              (wake-fn max-eid)))
                                          (catch Exception ex
                                            (when (conn/drop-if-broken! connection)
                                              (reset! lock nil))
                                            (when (= :ottla/shutdown (exception-handler ex))
                                              (.shutdown executor)
                                              (on-shutdown)))))))]
        (Worker. executor connection lock wake-fn selection stats await-close-ms))
      (catch Throwable t
        (.close ^Closeable connection)
        (throw t)))))
