(ns ottla.listener-test
  (:require [clojure.test :as test :refer [deftest is testing]]
            [ottla.test-helpers :as th :refer [*config*]]
            [ottla.core :as ottla]
            [ottla.consumer :as consumer]
            [ottla.listener :as listener]
            [ottla.protocols :as p]
            [pg.core :as pg])
  (:import [java.net ServerSocket Socket]
           [java.util.concurrent Executors ExecutorService ScheduledExecutorService]))

(test/use-fixtures :each
  th/instrument-fixture
  th/config-fixture
  th/connection-fixture)

(defn- eventually
  "Poll `pred` every 10ms until it returns truthy or `ms` elapse. Returns
  the last result."
  [ms pred]
  (let [deadline (+ (System/currentTimeMillis) ms)]
    (loop []
      (let [r (pred)]
        (if (or r (> (System/currentTimeMillis) deadline))
          r
          (do (Thread/sleep 10) (recur)))))))

(defn- collector []
  (let [seen (atom [])]
    [seen (fn [_ recs] (swap! seen into (map :key recs)))]))

(defn- text-topic! [topic]
  (ottla/add-topic! *config* topic {:key-type :text :value-type :text}))

(defn- append! [topic k]
  (ottla/append-one! *config* topic {:key k :value k}))

(def ^:private consumer-config #(dissoc *config* :conn))

;; Long enough that a delivery within the test's wait can only have come
;; from a notification, not a poll.
(def ^:private no-poll-ms 60000)

(deftest shared-listener-test
  (text-topic! "aa")
  (text-topic! "bb")
  (with-open [listener (ottla/start-listener *config*)]
    (let [[aa-1 h-aa-1] (collector)
          [aa-2 h-aa-2] (collector)
          [bb h-bb] (collector)
          opts {:poll-ms no-poll-ms}]
      (with-open [_c-aa-2 (ottla/start-listening-consumer (consumer-config) listener {:topic "aa" :group "two"} h-aa-2 opts)
                  c-bb (ottla/start-listening-consumer (consumer-config) listener {:topic "bb"} h-bb opts)]
        (with-open [_c-aa-1 (ottla/start-listening-consumer (consumer-config) listener {:topic "aa" :group "one"} h-aa-1 opts)]
          (append! "aa" "a1")
          (append! "bb" "b1")
          (is (eventually 2000 #(= ["a1"] @aa-1)))
          (is (eventually 2000 #(= ["a1"] @aa-2)))
          (is (eventually 2000 #(= ["b1"] @bb))))
        (testing "closing one consumer leaves the others subscribed"
          (append! "aa" "a2")
          (is (eventually 2000 #(= ["a1" "a2"] @aa-2)))
          (is (= ["a1"] @aa-1)))
        (is (= :running (:state (consumer/status c-bb))))
        (is (eventually 2000 #(:listening? (consumer/status c-bb))) "a consumer on a shared listener is listening")))))

(deftest poll-only-consumer-test
  (text-topic! "polled")
  (let [[seen handler] (collector)]
    (with-open [_c (ottla/start-poll-only-consumer (consumer-config) {:topic "polled"} handler
                                                 {:poll-ms 50})]
      (append! "polled" "p1")
      (is (eventually 2000 #(= ["p1"] @seen)))
      (append! "polled" "p2")
      (is (eventually 2000 #(= ["p1" "p2"] @seen)))
      (is (false? (:listening? (consumer/status _c)))))))

(deftest shared-scheduler-test
  (text-topic! "sched")
  (let [^ScheduledExecutorService scheduler (Executors/newScheduledThreadPool 1)
        [seen-1 h-1] (collector)
        [seen-2 h-2] (collector)]
    (try
      (with-open [_c1 (ottla/start-poll-only-consumer (consumer-config) {:topic "sched" :group "one"} h-1
                                                    {:scheduler scheduler :poll-ms 50})
                  _c2 (ottla/start-standalone-consumer (consumer-config) {:topic "sched" :group "two"} h-2
                                            {:scheduler scheduler :poll-ms no-poll-ms})]
        (append! "sched" "s1")
        (is (eventually 2000 #(= ["s1"] @seen-1)) "polled on the shared scheduler")
        (is (eventually 2000 #(= ["s1"] @seen-2)) "notified through its own listener"))
      (is (not (.isShutdown scheduler)) "consumers leave a passed-in scheduler running")
      (finally
        (.shutdownNow scheduler)))))

(deftest listener-on-passed-executor-test
  (text-topic! "exec")
  (let [app-name "ottla-listener-executor-test"
        listener-conn-map (assoc th/conn-params :pg-params {"application_name" app-name})
        backends #(pg/execute th/*conn*
                              "select pid from pg_stat_activity where application_name = $1"
                              {:params [app-name]})
        ^ExecutorService executor (Executors/newCachedThreadPool)
        [seen handler] (collector)
        listener-ref (atom nil)]
    (try
      (with-open [listener (ottla/start-listener *config* {:executor executor
                                                           :conn-map listener-conn-map})
                  _c (ottla/start-listening-consumer (consumer-config) listener {:topic "exec"} handler
                                                         {:poll-ms no-poll-ms})]
        (reset! listener-ref listener)
        (append! "exec" "e1")
        (is (eventually 2000 #(= ["e1"] @seen)))
        ;; e1 may arrive through the consumer's first poll, before the listener
        ;; has started LISTENing
        (is (eventually 2000 #(= {:state :running :connected? true :listening? true :topics #{"exec"} :reconnects 0}
                                 (p/status listener)))))
      (is (= :terminated (:state (p/status @listener-ref)))
          "closing waits for the listener to stop")
      (is (eventually 2000 #(empty? (backends))) "closing the listener closes its connection")
      (is (not (.isShutdown executor)) "the listener leaves a passed-in executor running")
      (finally
        (.shutdownNow executor)))))

(deftest listener-reconnect-test
  (text-topic! "flaky")
  (let [app-name "ottla-listener-reconnect-test"
        listener-conn-map (assoc th/conn-params :pg-params {"application_name" app-name})
        backends #(pg/execute th/*conn*
                              "select pid from pg_stat_activity where application_name = $1"
                              {:params [app-name]})
        [seen handler] (collector)]
    (with-open [listener (ottla/start-listener *config* {:conn-map listener-conn-map :reconnect-ms 50})
                _c (ottla/start-listening-consumer (consumer-config) listener {:topic "flaky"} handler
                                                       {:poll-ms no-poll-ms})]
      (append! "flaky" "f1")
      (is (eventually 2000 #(= ["f1"] @seen)))
      (let [[{:keys [pid]}] (backends)]
        (is pid "the listener connection is visible")
        ;; f1 may arrive through the first poll, before the listener LISTENs
        (is (eventually 2000 #(:listening? (consumer/status _c))))
        (pg/execute th/*conn* "select pg_terminate_backend($1)" {:params [pid]})
        ;; Appended while the listener is down; the notification is lost,
        ;; so this arrives through the wake-up after re-LISTENing.
        (append! "flaky" "f2")
        (is (eventually 2000 #(= ["f1" "f2"] @seen)))
        (is (eventually 2000 #(let [[{new-pid :pid}] (backends)]
                                (and new-pid (not= pid new-pid))))
            "the listener reconnected")
        (is (pos? (:reconnects (p/status listener))))
        (is (eventually 2000 #(:listening? (consumer/status _c))) "listening again after reconnecting")
        (append! "flaky" "f3")
        (is (eventually 2000 #(= ["f1" "f2" "f3"] @seen)))))))

(defn- start-proxy!
  "A TCP proxy to the test database. `(drop!)` silently drops every
  connection open through it, like a NAT or load balancer forgetting
  them: both sockets stay open, but whatever either side sends is
  discarded, with no reset or close. Connections made afterwards work.
  Returns `[port drop! close]`."
  [{:keys [host port]}]
  (let [server (ServerSocket. 0)
        conns (atom #{})
        pump (fn [^Socket from ^Socket to dropped?]
               (future
                 (try
                   (let [in (.getInputStream from)
                         out (.getOutputStream to)
                         buf (byte-array 8192)]
                     (loop []
                       (let [n (.read in buf)]
                         (when (pos? n)
                           (when-not @dropped?
                             (.write out buf 0 n)
                             (.flush out))
                           (recur)))))
                   (catch Exception _))))]
    (future
      (try
        (while true
          (let [client (.accept server)
                upstream (Socket. ^String host (int port))
                dropped? (atom false)]
            (swap! conns conj [client upstream dropped?])
            (pump client upstream dropped?)
            (pump upstream client dropped?)))
        (catch Exception _)))
    [(.getLocalPort server)
     (fn drop! []
       (doseq [[_ _ dropped?] @conns]
         (reset! dropped? true)))
     (fn close []
       (.close server)
       (doseq [[^Socket client ^Socket upstream] @conns]
         (.close client)
         (.close upstream)))]))

(deftest listener-detects-dropped-connection-test
  (text-topic! "dropped")
  (let [[port drop! close-proxy] (start-proxy! th/conn-params)
        [seen handler] (collector)]
    (try
      (with-open [listener (ottla/start-listener *config* {:conn-map (assoc th/conn-params
                                                                            :port port
                                                                            :so-timeout 500)
                                                           :await-timeout-ms 100
                                                           :reconnect-ms 50})
                  c (ottla/start-listening-consumer (consumer-config) listener {:topic "dropped"} handler
                                                    {:poll-ms no-poll-ms})]
        (is (eventually 2000 #(:listening? (consumer/status c))))
        (testing "pinging an idle, healthy connection"
          ;; Several idle waits, so several pings
          (Thread/sleep 500)
          (append! "dropped" "d1")
          (is (eventually 2000 #(= ["d1"] @seen)))
          (is (zero? (:reconnects (p/status listener))) "doesn't reconnect"))
        (testing "a silently dropped connection"
          (drop!)
          ;; Its notification is lost, so this arrives through the wake-up
          ;; after reconnecting
          (append! "dropped" "d2")
          (is (eventually 5000 #(= ["d1" "d2"] @seen)))
          (is (pos? (:reconnects (p/status listener))) "is detected, and the listener reconnects")
          (is (eventually 2000 #(:listening? (consumer/status c))) "listening again after reconnecting")
          (append! "dropped" "d3")
          (is (eventually 2000 #(= ["d1" "d2" "d3"] @seen)))))
      (finally
        (close-proxy)))))

(deftest listener-shutdown-before-start-test
  (testing "a listener whose task never started still terminates on close"
    (let [^ExecutorService executor (Executors/newSingleThreadExecutor)
          release (promise)]
      (try
        ;; Occupy the executor's only thread, so the listener's task stays queued
        (.submit executor ^Runnable (fn [] @release))
        (let [l (ottla/start-listener *config* {:executor executor})]
          (is (= :running (:state (p/status l))))
          (is (not (:connected? (p/status l))))
          (.close ^java.io.Closeable l)
          (is (= :terminated (:state (p/status l)))))
        (finally
          (deliver release true)
          (.shutdownNow executor))))))

(deftest subscription-test
  (with-open [l (ottla/start-listener *config*)]
    (let [sub (listener/subscribe l "subbed" (fn [_]))]
      (is (eventually 2000 #(:listening? (p/status sub))))
      (is (= {:state :running :topic "subbed" :listening? true} (p/status sub)))
      (is (= (str "#Subscription" (pr-str (p/status sub))) (str sub)))
      (.close ^java.io.Closeable sub)
      (.close ^java.io.Closeable sub)
      (is (= {:state :terminated :topic "subbed" :listening? false} (p/status sub)))
      (is (empty? (:topics (p/status l))) "closing the last subscription removes its topic")
      (is (:listening? (p/status l)) "the listener keeps listening"))))

(deftest subscribe-while-listening-test
  (with-open [l (ottla/start-listener *config*)]
    (is (eventually 2000 #(:listening? (p/status l))))
    (let [wakes (atom [])
          sub (listener/subscribe l "late" #(swap! wakes conj %))]
      (is (= [nil] @wakes) "a subscriber to a listening listener is woken at once")
      (is (:listening? (p/status sub)) "and is listening at once")
      (.close ^java.io.Closeable sub))))

(deftest routes-by-topic-test
  (with-open [l (ottla/start-listener *config*)]
    (let [a (atom [])
          b (atom [])
          _sa (listener/subscribe l "ta" #(swap! a conj %))
          _sb (listener/subscribe l "tb" #(swap! b conj %))]
      (is (eventually 2000 #(:listening? (p/status l))))
      (is (eventually 2000 #(and (= [nil] @a) (= [nil] @b))) "catch-up wakes")
      (pg/notify th/*conn* "ottla" "ta:7")
      (pg/notify th/*conn* "ottla" "tb:x")
      (pg/notify th/*conn* "ottla" "tc:9")
      (pg/notify th/*conn* "ottla" "junk")
      (pg/notify th/*conn* "ta" "8")
      (is (eventually 2000 #(and (= [nil 7] @a) (= [nil nil] @b))))
      (Thread/sleep 100)
      (is (= [nil 7] @a) "other topics, malformed payloads, and other channels don't wake it")
      (is (= [nil nil] @b)))))
