(ns ottla.consumer
  "A consumer is a worker (see `ottla.worker`) plus what wakes it: a poll
  schedule and, optionally, a listener's notifications. The listener is
  either the consumer's own or shared with other consumers."
  (:require [ottla.postgresql :as postgres]
            [ottla.listener :as listener]
            [ottla.protocols :as p]
            [ottla.threads :as threads]
            [ottla.worker :as worker])
  (:import [java.io Closeable]
           [java.util.concurrent
            ScheduledExecutorService
            ScheduledFuture
            TimeUnit]
           [ottla.worker Worker]))

(set! *warn-on-reflection* true)

(defn- ->thread-prefix [{:keys [topic group]}]
  (str "ottla-" (postgres/normalize-identifier-name topic) "-" (postgres/normalize-identifier-name group)))

;; Re-exported from ottla.protocols, where they're shared with the worker
(def status p/status)

(deftype Consumer [^Worker worker
                   ^ScheduledFuture poll-future
                   ^ScheduledExecutorService scheduler
                   own-scheduler?
                   ^Closeable subscription
                   own-listener]

  p/IShutdown
  (graceful-shutdown [_]
    ;; Stop the wake-ups first, then the worker
    (.cancel poll-future false)
    (some-> subscription .close)
    (some-> own-listener p/graceful-shutdown)
    (when own-scheduler?
      (.shutdownNow scheduler))
    (p/graceful-shutdown worker))

  (shutdown-await [this await-time-ms]
    (p/graceful-shutdown this)
    (p/shutdown-await worker await-time-ms)
    (some-> own-listener (p/shutdown-await await-time-ms)))

  p/IStatus
  (status [_]
    (assoc (p/status worker)
           :listening? (boolean (some-> subscription p/status :listening?))))

  Closeable
  (close [this]
    (p/graceful-shutdown this)
    (.close worker)
    (some-> ^Closeable own-listener .close))

  Object
  (toString [this]
    (let [{:keys [state topic group]} (p/status this)]
      (str "#Consumer" (pr-str {:state state :topic topic :group group})))))

(def default-exception-handler worker/default-exception-handler)

(defn- start*
  "Start a consumer whose worker is woken by `listener`'s notifications (if
  any) and by polling. `own-listener`, if any, is closed with the consumer."
  ^Consumer
  [config selection handler listener own-listener
   {:keys [poll-ms scheduler]
    :or {poll-ms 15000}
    :as opts}]
  (assert (or (nil? scheduler) (instance? ScheduledExecutorService scheduler))
          ":scheduler must be a java.util.concurrent.ScheduledExecutorService")
  (let [{:keys [topic] :as selection} (postgres/normalize-selection selection)
        thread-prefix (->thread-prefix selection)
        consumer (promise)
        ^Worker worker (worker/start-worker config selection handler
                                            (assoc opts
                                                   :thread-name (str thread-prefix "-worker")
                                                   ;; The handler asked to shut down: stop the wake-ups too
                                                   :on-shutdown #(p/graceful-shutdown @consumer)))
        own-scheduler? (nil? scheduler)
        wake #(worker/wake! worker %)
        subscription (volatile! nil)]
    (try
      (let [^ScheduledExecutorService scheduler (or scheduler (threads/scheduler (str thread-prefix "-scheduler")))
            ;; Subscribe before the first poll, so anything committed after
            ;; that poll's snapshot produces a wake-up.
            _ (when listener
                (vreset! subscription (listener/subscribe listener topic wake)))
            poll-future (.scheduleAtFixedRate scheduler
                                              ^Runnable (fn* [] (wake nil))
                                              0 poll-ms TimeUnit/MILLISECONDS)]
        (deliver consumer (Consumer. worker poll-future scheduler own-scheduler? @subscription own-listener))
        @consumer)
      (catch Throwable t
        (some-> ^Closeable @subscription .close)
        (.close worker)
        (throw t)))))

(defn start-standalone-consumer
  "Start a standalone consumer, with a listener of its own. See
  `ottla.core/start-standalone-consumer`."
  ^Consumer
  [config selection handler
   {:keys [exception-handler listen-min-ms listen-max-ms listen-ms reconnect-ms await-close-ms]
    :or {listen-min-ms 10
         await-close-ms 1000
         reconnect-ms 2000
         exception-handler default-exception-handler}
    :as opts}]
  (let [own-listener (listener/start-listener
                      config
                      {:thread-name (str (->thread-prefix (postgres/normalize-selection selection))
                                         "-listener")
                       :listen-min-ms listen-min-ms
                       ;; :listen-ms is an alias for :listen-max-ms
                       :listen-max-ms (or listen-max-ms listen-ms 250)
                       :reconnect-ms reconnect-ms
                       ;; Like the worker, connect from the option if given
                       :conn-map (:conn-map opts)
                       :await-close-ms await-close-ms
                       :exception-handler exception-handler})]
    (try
      (start* config selection handler own-listener own-listener opts)
      (catch Throwable t
        (.close ^Closeable own-listener)
        (throw t)))))

(defn start-listening-consumer
  "Start a consumer that shares `listener`. See
  `ottla.core/start-listening-consumer`."
  ^Consumer
  [config listener selection handler opts]
  (assert (listener/listener? listener)
          "listener must be a listener (see start-listener)")
  (start* config selection handler listener nil opts))

(defn start-poll-only-consumer
  "Start a poll-only consumer, with no listener. See
  `ottla.core/start-poll-only-consumer`."
  ^Consumer
  [config selection handler opts]
  (start* config selection handler nil nil opts))
