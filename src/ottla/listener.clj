(ns ottla.listener
  "A LISTEN/NOTIFY connection that can be shared by many consumers.

  Every topic's trigger NOTIFYs on one channel, `ottla`, with the payload
  `<topic>:<eid>`, so a listener LISTENs once per connection and routes
  notifications to its subscribers by topic. Subscribing and
  unsubscribing never touch the connection.

  The listener runs a single long-lived loop task on an ExecutorService
  (by default one of its own, with a single thread). The loop owns the
  connection, so the connection is never used concurrently. Each pass
  dispatches any pending notifications."
  (:require [clojure.tools.logging :as log]
            [ottla.connection :as conn]
            [ottla.postgresql :as postgres]
            [ottla.protocols :as p]
            [ottla.threads :as threads]
            [pg.core :as pg])
  (:import [java.io Closeable]
           [java.util.concurrent CountDownLatch ExecutorService Executors Future TimeUnit]))

(set! *warn-on-reflection* true)

(defprotocol IListener
  (subscribe [listener topic wake-fn]
    "Call `(wake-fn eid)` for each notification of new records on `topic`,
    where eid is the highest eid appended (nil if the payload has none).
    `(wake-fn nil)` is also called whenever the listener starts listening
    (initially and after a reconnect), and on subscribing if it already
    is, since notifications sent before then are lost to the subscriber.
    Returns a `Subscription`: close it to unsubscribe, and see its
    `status` for whether the listener is currently listening."))

(defn default-exception-handler
  [^Exception e]
  (log/error e "Uncaught exception in listener"))

(defn- wake! [f eid exception-handler]
  (try
    (f eid)
    (catch Exception e
      (exception-handler e))))

(defn- stop? [{:keys [closed?]}]
  (or closed?
      (.isInterrupted (Thread/currentThread))))

(defn- listen-loop!
  "Listen on `conn` until stopped or the connection fails. LISTENs on the
  notify channel and gives every current subscriber a catch-up wake (a
  later subscriber wakes itself), then repeatedly dispatches pending
  notifications. Sleeps between passes with adaptive backoff:
  `listen-min-ms` right after activity, doubling while idle up to
  `listen-max-ms`."
  [conn {:keys [state listen-min-ms listen-max-ms exception-handler]}]
  (pg/listen conn postgres/notify-channel)
  ;; Atomically with :listening?, so each subscriber gets exactly one
  ;; catch-up wake: from here, or from subscribe
  (let [[{:keys [subs]}] (swap-vals! state assoc :listening? true)]
    (doseq [fs (vals subs)
            f (vals fs)]
      (wake! f nil exception-handler)))
  (loop [delay-ms listen-min-ms]
    (when-not (stop? @state)
      (pg/poll-notifications conn)
      (let [notifications (pg/drain-notifications conn)
            subs (:subs @state)]
        (doseq [{:keys [message]} notifications
                :let [[topic eid] (postgres/parse-notification message)]
                f (vals (get subs topic))]
          (wake! f eid exception-handler))
        (let [next-delay (if (seq notifications)
                           listen-min-ms
                           (min listen-max-ms (* 2 delay-ms)))]
          (Thread/sleep (long next-delay))
          (recur next-delay))))))

(defn- run-listener!
  "The listener's task: connect and listen, reconnecting after failures,
  until the listener is closed or the thread is interrupted."
  [{:keys [state connection] :as listener}]
  (try
    (loop []
      (when-not (stop? @state)
        (let [continue?
              (try
                ;; Wait out reconnect-ms after a failure
                (Thread/sleep (long (conn/wait-ms connection)))
                (when-let [c (conn/connection! connection)]
                  (listen-loop! c listener))
                (not (stop? @state))
                (catch InterruptedException _
                  false)
                (catch Exception e
                  (if (stop? @state)
                    false
                    (do
                      (log/error e "Error in listener")
                      true)))
                (finally
                  ;; LISTEN is per connection
                  (swap! state assoc :listening? false)
                  (conn/failed! connection)))]
          (when continue?
            (recur)))))
    (finally
      (.close ^Closeable connection))))

(deftype Subscription [state topic id closed?]
  p/IStatus
  (status [_]
    (let [closed? @closed?]
      {:state (if closed? :terminated :running)
       :topic topic
       ;; The listener clears :listening? whenever it disconnects
       :listening? (and (not closed?)
                        (boolean (:listening? @state)))}))

  Closeable
  (close [_]
    (when (compare-and-set! closed? false true)
      (swap! state (fn [s]
                     (let [s (update-in s [:subs topic] dissoc id)]
                       (if (empty? (get-in s [:subs topic]))
                         (update s :subs dissoc topic)
                         s))))))

  Object
  (toString [this]
    (str "#Subscription" (pr-str (p/status this)))))

(defrecord Listener [state ^CountDownLatch terminated connection listen-min-ms listen-max-ms
                     exception-handler ^ExecutorService executor close-executor?
                     await-close-ms]
  IListener
  (subscribe [_ topic wake-fn]
    (let [id (Object.)
          [old] (swap-vals! state update-in [:subs topic] assoc id wake-fn)]
      ;; Already listening, so the loop won't give this one a catch-up wake
      (when (:listening? old)
        (wake! wake-fn nil exception-handler))
      (Subscription. state topic id (atom false))))

  p/IShutdown
  (graceful-shutdown [_]
    ;; There's no work in progress to drain: stop the loop, interrupting
    ;; its sleep. It closes its connection on the way out.
    (let [[old] (swap-vals! state (fn [s]
                                    (cond-> (assoc s :closed? true)
                                      (= :pending (:task s)) (assoc :task :skipped))))]
      ;; A task that never started (e.g. queued on a busy executor) never will
      (when (= :pending (:task old))
        (.countDown terminated)))
    (some-> ^Future (:future @state) (.cancel true))
    (when close-executor?
      (.shutdown executor)))

  (shutdown-await [this await-time-ms]
    (p/graceful-shutdown this)
    (try
      (when-not (.await terminated await-time-ms TimeUnit/MILLISECONDS)
        (log/warnf "Listener didn't stop within %dms" await-time-ms)
        (when close-executor?
          (.shutdownNow executor)))
      (catch InterruptedException _
        (when close-executor?
          (.shutdownNow executor))
        (.interrupt (Thread/currentThread)))))

  p/IStatus
  (status [_]
    (let [{:keys [closed? listening? subs]} @state
          {:keys [connected? reconnects]} (p/status connection)]
      {:state (cond
                (zero? (.getCount terminated)) :terminated
                closed? :shutdown
                :else :running)
       :connected? connected?
       :listening? listening?
       :topics (set (keys subs))
       :reconnects reconnects}))

  Closeable
  (close [this]
    (p/shutdown-await this await-close-ms)))

(defn listener? [x]
  (satisfies? IListener x))

(defn start-listener
  "Start a listener. See `ottla.core/start-listener`.

  `:thread-name` (undocumented) names the thread of a listener-owned
  executor."
  [{:keys [conn-map]}
   {:keys [executor listen-min-ms listen-max-ms reconnect-ms exception-handler thread-name
           await-close-ms]
    listen-conn-map :conn-map
    :or {listen-min-ms 10
         listen-max-ms 250
         reconnect-ms 2000
         await-close-ms 1000
         exception-handler default-exception-handler
         thread-name "ottla-listener"}}]
  (let [conn-map (or listen-conn-map conn-map)
        _ (assert (map? conn-map) "conn-map must be a connection map")
        _ (assert (or (nil? executor) (instance? ExecutorService executor))
                  ":executor must be a java.util.concurrent.ExecutorService")
        close-executor? (nil? executor)
        ^ExecutorService executor (or executor
                                      (Executors/newSingleThreadExecutor
                                       (threads/thread-factory thread-name)))
        listener (map->Listener
                  {:state (atom {:subs {}
                                 :closed? false
                                 ;; The loop task: :pending, :running, :done, or :skipped
                                 :task :pending
                                 :listening? false})
                   :terminated (CountDownLatch. 1)
                   :connection (conn/reconnection-connection conn-map {:reconnect-ms reconnect-ms
                                                                       :label "Listener"})
                   ;; Never start above the ceiling (e.g. a small max means "fixed delay")
                   :listen-min-ms (min listen-min-ms listen-max-ms)
                   :listen-max-ms listen-max-ms
                   :exception-handler exception-handler
                   :executor executor
                   :close-executor? close-executor?
                   :await-close-ms await-close-ms})
        {:keys [state ^CountDownLatch terminated]} listener
        task (fn []
               ;; Unless shut down before it started
               (when (= :pending (:task (first (swap-vals! state (fn [s]
                                                                   (cond-> s
                                                                     (= :pending (:task s)) (assoc :task :running)))))))
                 (try
                   (run-listener! listener)
                   (finally
                     (swap! state assoc :task :done)
                     (.countDown terminated)))))]
    (swap! state assoc :future (.submit executor ^Runnable task))
    listener))
