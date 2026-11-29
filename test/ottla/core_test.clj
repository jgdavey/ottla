(ns ottla.core-test
  (:require [clojure.test :as test :refer [deftest is]]
            [ottla.test-helpers :as th :refer [*config*]]
            [ottla.serde.edn :refer [serialize-edn-bytea deserialize-bytea-edn]]
            [ottla.core :as ottla]
            [ottla.consumer :as consumer]
            [ottla.specs]
            [clojure.spec.gen.alpha :as gen]
            [matcher-combinators.test]
            [matcher-combinators.matchers :as m]
            [pg.core :as pg]))

(def max-wait-ms 150)

(test/use-fixtures :each
  th/instrument-fixture
  th/config-fixture
  th/connection-fixture)

(deftest test-consumer
  (let [topic "so_good"
        _ (ottla/add-topic! *config* topic {:value-type :bytea})
        p (promise)
        records (atom [])
        ex (atom [])
        handler (fn [_ recs]
                  (swap! records into recs)
                  (deliver p :received))
        ex-handler #(swap! ex conj %)]
    (is (= 1 (-> (pg/execute th/*conn* "select 1 as one")
                 first
                 :one)))
    (with-open [consumer (ottla/start-consumer (dissoc *config* :conn)
                                               {:topic topic}
                                               handler
                                               {:deserialize-key deserialize-bytea-edn
                                                :deserialize-value deserialize-bytea-edn
                                                :exception-handler ex-handler})]
      (ottla/append! *config* topic [{:key 1 :value 42}] {:serialize-key serialize-edn-bytea
                                                          :serialize-value serialize-edn-bytea})
      (is (= :received (deref p max-wait-ms :timed-out)))
      (is (= (str consumer) (str "#Consumer" (pr-str {:state :running :topic topic :group "default"}))))
      (is (match? {:state :running
                   :topic topic
                   :group "default"
                   :record-count 1
                   :last-processed-at (m/pred #(instance? java.time.Instant %))}
                  (consumer/status consumer))))
    (is (= [] (mapv Throwable->map @ex)))
    (is (= [{:meta nil :key 1 :value 42 :topic topic}]
           (mapv #(dissoc % :eid :timestamp) @records)))))

(deftest test-offset-fns-default-the-group
  (let [topic "offset_default_group"
        _ (ottla/add-topic! *config* topic {:key-type :text :value-type :text})
        _ (ottla/ensure-subscription *config* topic)
        cursor #(->> (ottla/list-subscriptions *config*)
                     (filter (comp #{topic} :topic))
                     first
                     :offset)]
    (ottla/append! *config* topic [{:key "k" :value "a"} {:key "k" :value "b"}])
    (is (true? (ottla/commit-offset! *config* topic {:eid 2})))
    (is (= 2 (cursor)))
    (is (true? (ottla/reset-consumer-offset! *config* {:topic topic} 1)))
    (is (= 1 (cursor)))))

(deftest test-manual-full-batch-without-commit-does-not-refetch
  (let [topic "manual_no_commit"
        _ (ottla/add-topic! *config* topic {:key-type :text :value-type :text})
        calls (atom 0)
        ex (atom [])]
    (ottla/append! *config* topic (for [i (range 5)] {:key "k" :value (str i)}))
    (with-open [_consumer (ottla/start-poll-only-consumer (dissoc *config* :conn)
                                                          {:topic topic :commit-mode :manual}
                                                          (fn [_ _] (swap! calls inc))
                                                          {:max-records 2
                                                           :exception-handler #(swap! ex conj %)})]
      (Thread/sleep 300))
    (is (= 1 @calls) "a full batch the handler didn't commit isn't fetched again")
    (is (= [] (mapv Throwable->map @ex)))))

(deftest test-manual-full-batches-with-commits-drain
  (let [topic "manual_commit"
        _ (ottla/add-topic! *config* topic {:key-type :text :value-type :text})
        selection {:topic topic :commit-mode :manual}
        records (atom [])
        ex (atom [])]
    (ottla/append! *config* topic (for [i (range 5)] {:key "k" :value (str i)}))
    (with-open [_consumer (ottla/start-poll-only-consumer (dissoc *config* :conn)
                                                          selection
                                                          (fn [config recs]
                                                            (swap! records into recs)
                                                            (ottla/commit-offset! config selection (peek recs)))
                                                          {:max-records 2
                                                           :exception-handler #(swap! ex conj %)})]
      (loop [i 0]
        (when (and (< (count @records) 5) (< i 50))
          (Thread/sleep 10)
          (recur (inc i)))))
    (is (= ["0" "1" "2" "3" "4"] (mapv :value @records))
        "full batches that were committed are followed straight away by the next")
    (is (= [] (mapv Throwable->map @ex)))))

(defn- wait-until
  [pred]
  (loop [i 0]
    (when (and (not (pred)) (< i 100))
      (Thread/sleep 10)
      (recur (inc i)))))

(deftest test-one-active-consumer-per-group
  (let [topic "standby"
        _ (ottla/add-topic! *config* topic {:key-type :text :value-type :text})
        config (dissoc *config* :conn)
        a-records (atom [])
        b-records (atom [])
        ex (atom [])
        opts {:poll-ms 20 :exception-handler #(swap! ex conj %)}
        a (ottla/start-poll-only-consumer config topic (fn [_ recs] (swap! a-records into recs)) opts)]
    (try
      (wait-until #(:active? (consumer/status a)))
      (with-open [b (ottla/start-poll-only-consumer config topic (fn [_ recs] (swap! b-records into recs)) opts)]
        (ottla/append! *config* topic [{:key "k" :value "one"}])
        (wait-until #(seq @a-records))
        (Thread/sleep 100)
        (is (:active? (consumer/status a)))
        (is (not (:active? (consumer/status b))) "a second consumer in the group waits as a standby")
        (is (= ["one"] (mapv :value @a-records)))
        (is (= [] @b-records))

        (.close a)
        (wait-until #(:active? (consumer/status b)))
        (is (:active? (consumer/status b)) "the standby takes over once the active consumer closes")
        (ottla/append! *config* topic [{:key "k" :value "two"}])
        (wait-until #(seq @b-records))
        (is (= ["two"] (mapv :value @b-records)) "and picks up where it left off"))
      (is (= [] (mapv Throwable->map @ex)))
      (finally
        (.close a)))))

(deftest test-standby-takes-over-when-active-connection-dies
  (let [topic "standby_failover"
        _ (ottla/add-topic! *config* topic {:key-type :text :value-type :text})
        config (dissoc *config* :conn)
        pids (atom {})
        b-records (atom [])
        opts {:poll-ms 20 :exception-handler (fn [_])}]
    (with-open [a (ottla/start-poll-only-consumer config topic
                                                  (fn [cfg _] (swap! pids assoc :a (.getPid ^org.pg.Connection (:conn cfg))))
                                                  opts)]
      (wait-until #(:active? (consumer/status a)))
      (with-open [b (ottla/start-poll-only-consumer config topic (fn [_ recs] (swap! b-records into recs)) opts)]
        (ottla/append! *config* topic [{:key "k" :value "one"}])
        (wait-until #(:a @pids))
        ;; Kill the active consumer's session: its lock goes with it
        (pg/execute th/*conn* "select pg_terminate_backend($1)" {:params [(:a @pids)]})
        (wait-until #(:active? (consumer/status b)))
        (is (:active? (consumer/status b)))
        (ottla/append! *config* topic [{:key "k" :value "two"}])
        (wait-until #(seq @b-records))
        (is (= ["two"] (mapv :value @b-records)))
        (is (not (:active? (consumer/status a)))
            "the consumer whose session died comes back as a standby")))))

(deftest test-consumers-ignore-the-configs-conn
  (let [topic "config_pool"
        _ (ottla/add-topic! *config* topic {:key-type :text :value-type :text})
        pool (pg/pool (assoc th/conn-params :pool-min-size 1 :pool-max-size 2))
        ;; One config for producers and consumers
        config (assoc (dissoc *config* :conn) :conn pool)
        records (atom [])
        ex (atom [])]
    (try
      (with-open [_c (ottla/start-poll-only-consumer config topic
                                                     (fn [cfg recs]
                                                       (is (not (pg/pool? (:conn cfg)))
                                                           "the handler gets the consumer's own connection")
                                                       (swap! records into recs))
                                                     {:poll-ms 20 :exception-handler #(swap! ex conj %)})]
        (is (= 0 (.usedCount pool)) "the consumer doesn't borrow from the config's pool")
        (ottla/append! config topic [{:key "k" :value "one"}])
        (loop [i 0]
          (when (and (empty? @records) (< i 100))
            (Thread/sleep 10)
            (recur (inc i)))))
      (is (= ["one"] (mapv :value @records)))
      (is (= 1 (-> (pg/execute pool "select 1 as one") first :one))
          "closing the consumer leaves the config's pool open")
      (is (= [] (mapv Throwable->map @ex)))
      (finally
        (pg/close pool)))))

(deftest test-consumer-conn-map-option
  (let [topic "consumer_conn_map"
        _ (ottla/add-topic! *config* topic {:key-type :text :value-type :text})
        app-name "ottla-consumer-conn-map-test"
        backends #(pg/execute th/*conn*
                              "select pid from pg_stat_activity where application_name = $1"
                              {:params [app-name]})]
    (with-open [_c (ottla/start-consumer (dissoc *config* :conn) topic (fn [_ _])
                                         {:conn-map (assoc th/conn-params :pg-params {"application_name" app-name})})]
      ;; Both connect asynchronously
      (wait-until #(= 2 (count (backends))))
      (is (= 2 (count (backends))) "the worker and its own listener both connect from the option"))
    ;; Backends exit asynchronously
    (wait-until #(empty? (backends)))
    (is (empty? (backends)) "and close those connections when the consumer closes")))

(deftest test-consumer-reconnects
  (let [topic "consumer_reconnect"
        _ (ottla/add-topic! *config* topic {:key-type :text :value-type :text})
        pid (atom nil)
        records (atom [])]
    (with-open [c (ottla/start-poll-only-consumer (dissoc *config* :conn) topic
                                                  (fn [cfg recs]
                                                    (reset! pid (.getPid ^org.pg.Connection (:conn cfg)))
                                                    (swap! records into recs))
                                                  {:poll-ms 20 :reconnect-ms 20 :exception-handler (fn [_])})]
      (ottla/append! *config* topic [{:key "k" :value "one"}])
      (wait-until #(seq @records))
      (let [old-pid @pid]
        (pg/execute th/*conn* "select pg_terminate_backend($1)" {:params [old-pid]})
        (ottla/append! *config* topic [{:key "k" :value "two"}])
        (wait-until #(= 2 (count @records)))
        (is (= ["one" "two"] (mapv :value @records)) "carries on after reconnecting")
        (is (not= old-pid @pid) "on a new connection")
        (is (match? {:active? true :connected? true :reconnects 1} (consumer/status c)))))))

(deftest test-json-serde
  (let [topic "so_json"
        _ (ottla/add-topic! *config* topic)
        p (promise)
        records (atom [])
        ex (atom [])
        handler (fn [_ recs]
                  (swap! records into recs)
                  (deliver p :received))
        ex-handler #(swap! ex conj %)]
    (with-open [_consumer (ottla/start-consumer (dissoc *config* :conn)
                                                {:topic topic}
                                                handler
                                                {:deserialize-key :json
                                                 :deserialize-value :json
                                                 :exception-handler ex-handler})]
      (ottla/append! *config* topic [{:key 1 :value "42...."}] {:serialize-key :json
                                                                :serialize-value :json})
      (is (= :received (deref p max-wait-ms :timed-out))))
    (is (= [] (mapv Throwable->map @ex)))
    (is (= [{:meta nil :key 1 :value "42...." :topic topic}]
           (mapv #(dissoc % :eid :timestamp) @records)))))

(deftest test-json-column-type
  (let [topic "so_json"
        _ (ottla/add-topic! *config* topic :key-type :text :value-type :jsonb)
        p (promise)
        records (atom [])
        ex (atom [])
        handler (fn [_ recs]
                  (swap! records into recs)
                  (deliver p :received))
        ex-handler #(swap! ex conj %)
        msg {:meta {:foo 0} :key "1" :value {:a 1}}]
    (with-open [_consumer (ottla/start-consumer (dissoc *config* :conn)
                                                {:topic topic}
                                                handler
                                                {:deserialize-key :json
                                                 :deserialize-value :json
                                                 :exception-handler ex-handler})]
      (ottla/append! *config* topic [msg] {:serialize-key :json, :serialize-value :json})
      (is (= :received (deref p max-wait-ms :timed-out))))
    (is (= [] (mapv Throwable->map @ex)))
    (is (= [(assoc msg :topic topic)]
           (mapv #(dissoc % :eid :timestamp) @records)))
    (ottla/remove-topic! *config* topic))
  (let [topic "so_json"
        _ (ottla/add-topic! *config* topic :key-type :jsonb :value-type :bytea)
        p (promise)
        records (atom [])
        ex (atom [])
        handler (fn [_ recs]
                  (swap! records into recs)
                  (deliver p :received))
        ex-handler #(swap! ex conj %)
        msg {:meta {:foo 0} :key ["key"] :value {:a {:nested ["document"]}}}]
    (with-open [_consumer (ottla/start-consumer (dissoc *config* :conn)
                                                {:topic topic}
                                                handler
                                                {:deserialize-key :json
                                                 :deserialize-value :json
                                                 :exception-handler ex-handler})]
      (ottla/append! *config* topic [msg] {:serialize-value :json, :serialize-key :json})
      (is (= :received (deref p max-wait-ms :timed-out))))
    (is (= [] (mapv Throwable->map @ex)))
    (is (= [(assoc msg :topic topic)]
           (mapv #(dissoc % :eid :timestamp) @records)))))

(deftest test-stringy-types
  (let [topic "so_stringy"
        _ (ottla/add-topic! *config* topic :key-type :text)
        p (promise)
        records (atom [])
        ex (atom [])
        handler (fn [_ recs]
                  (swap! records into recs)
                  (deliver p :received))
        ex-handler #(swap! ex conj %)
        msg {:meta {:foo 0} :key "1" :value "FOOOO bar"}]
    (with-open [_consumer (ottla/start-consumer (dissoc *config* :conn)
                                                {:topic topic}
                                                handler
                                                {:deserialize-key :string
                                                 :deserialize-value :string
                                                 :exception-handler ex-handler})]
      (ottla/append! *config* topic [msg] {:serialize-key :string :serialize-value :string})
      (is (= :received (deref p max-wait-ms :timed-out))))
    (is (= [] (mapv Throwable->map @ex)))
    (is (= [(assoc msg :topic topic)]
           (mapv #(dissoc % :eid :timestamp) @records)))
    (ottla/remove-topic! *config* topic))
  (let [topic "more_strings"
        _ (ottla/add-topic! *config* topic :value-type :text)
        p (promise)
        records (atom [])
        ex (atom [])
        handler (fn [_ recs]
                  (swap! records into recs)
                  (deliver p :received))
        ex-handler #(swap! ex conj %)
        msg {:meta {:foo 0} :key "1" :value nil}]
    (with-open [_consumer (ottla/start-consumer (dissoc *config* :conn)
                                                {:topic topic}
                                                handler
                                                {:deserialize-key :string
                                                 :deserialize-value :string
                                                 :exception-handler ex-handler})]
      (ottla/append! *config* topic [msg] {:serialize-key :string :serialize-value :string})
      (is (= :received (deref p max-wait-ms :timed-out))))
    (is (= [] (mapv Throwable->map @ex)))
    (is (= [(assoc msg :topic topic)]
           (mapv #(dissoc % :eid :timestamp) @records)))))

(deftest test-edn-serde
  (let [topic "so_edn"
        _ (ottla/add-topic! *config* topic {:value-type :text :key-type :bytea})
        p (promise)
        records (atom [])
        ex (atom [])
        handler (fn [_ recs]
                  (swap! records into recs)
                  (deliver p :received))
        ex-handler #(swap! ex conj %)
        msg {:meta {:foo 0} :key "1" :value {:it [:a 2 3]}}]
    (with-open [_consumer (ottla/start-consumer (dissoc *config* :conn)
                                                {:topic topic}
                                                handler
                                                {:deserialize-key :edn
                                                 :deserialize-value :edn
                                                 :exception-handler ex-handler})]
      (ottla/append! *config* topic [msg] {:serialize-key :edn, :serialize-value :edn})
      (is (= :received (deref p max-wait-ms :timed-out))))
    (is (= [] (mapv Throwable->map @ex)))
    (is (= [(assoc msg :topic topic)]
           (mapv #(dissoc % :eid :timestamp) @records)))
    (ottla/remove-topic! *config* topic)))

(deftest test-consumer-ex-continue
  (let [topic "theproblem"
        _ (ottla/add-topic! *config* topic)
        r1 (promise)
        ex (promise)
        r3 (promise)
        handler (fn [_ [{:keys [key]}]]
                  (case (long key)
                    1 (deliver r1 :yes)
                    2 (throw (ex-info "Yikes" {}))
                    3 (deliver r3 :yes)))
        ex-handler (fn [e] (deliver ex e) :ok)]
    (with-open [consumer (ottla/start-consumer (dissoc *config* :conn)
                                               {:topic topic :commit-mode :auto}
                                               handler
                                               {:deserialize-key deserialize-bytea-edn
                                                :exception-handler ex-handler})]
      (ottla/append! *config* topic [{:key 1 :value 42}] {:serialize-key serialize-edn-bytea
                                                          :serialize-value serialize-edn-bytea})
      (is (not= :timed-out (deref r1 max-wait-ms :timed-out)))
      (is (= :running (:state (consumer/status consumer))))
      (ottla/append! *config* topic [{:key 2 :value 42}] {:serialize-key serialize-edn-bytea
                                                          :serialize-value serialize-edn-bytea})
      (is (not= :timed-out (deref ex max-wait-ms :timed-out)))
      (is (= :running (:state (consumer/status consumer))))
      (ottla/append! *config* topic [{:key 3 :value 42}] {:serialize-key serialize-edn-bytea
                                                          :serialize-value serialize-edn-bytea})
      (is (not= :timed-out (deref r3 max-wait-ms :timed-out)))
      (is (match? {:state :running
                   :topic topic
                   :group "default"
                   :record-count pos-int?
                   :last-processed-at (m/pred #(instance? java.time.Instant %))}
                  (consumer/status consumer))))))

(deftest test-consumer-tx-wrap-redelivers
  ;; :tx-wrap: a batch whose handler throws is rolled back and delivered
  ;; again, rather than skipped.
  (let [topic "retry_me"
        _ (ottla/add-topic! *config* topic)
        attempts (atom 0)
        delivered (atom [])
        ex (atom [])
        p (promise)
        handler (fn [_ recs]
                  (when (= 1 (swap! attempts inc))
                    (throw (ex-info "First attempt fails" {})))
                  (swap! delivered into (map :key recs))
                  (deliver p :ok))]
    (with-open [_consumer (ottla/start-consumer (dissoc *config* :conn)
                                                {:topic topic :commit-mode :tx-wrap}
                                                handler
                                                {:deserialize-key deserialize-bytea-edn
                                                 :poll-ms 50
                                                 :exception-handler #(swap! ex conj %)})]
      (ottla/append! *config* topic [{:key 1 :value 42}] {:serialize-key serialize-edn-bytea
                                                          :serialize-value serialize-edn-bytea})
      (is (= :ok (deref p 2000 :timed-out))))
    (is (= 2 @attempts))
    (is (= [1] @delivered))
    (is (= ["First attempt fails"] (mapv ex-message @ex)))
    (is (match? [{:topic topic :group "default" :lag 0}]
                (ottla/list-subscriptions *config*)))))

(deftest test-consumer-ex-shutdown
  (let [topic "theproblem"
        _ (ottla/add-topic! *config* topic)
        ex (promise)
        handler (fn [_ _]
                  (throw (ex-info "Yikes" {})))
        ex-handler (fn [e]
                     (deliver ex e)
                     ottla/shutdown)]
    (with-open [consumer (ottla/start-consumer (dissoc *config* :conn)
                                               {:topic topic}
                                               handler
                                               {:exception-handler ex-handler})]
      (ottla/append! *config* topic [{:key 1 :value 42}] {:serialize-key serialize-edn-bytea
                                                          :serialize-value serialize-edn-bytea})
      (is (match? {:state :running
                   :topic topic
                   :group "default"}
                  (consumer/status consumer)))
      (is (not= :timed-out (deref ex max-wait-ms :timed-out)))
      (Thread/sleep 10)
      (is (not= :running (:state (consumer/status consumer)))))))

(deftest test-list-subscriptions
  (is (= [] (ottla/list-subscriptions *config*)))
  (ottla/add-topic! *config* "events")
  (ottla/append! *config* "events" [{:key nil :value nil}
                                    {:key nil :value nil}])
  ;; No subscriptions yet — topics alone don't create them
  (is (= [] (ottla/list-subscriptions *config*))))

(deftest test-list-topics
  (is (= [] (ottla/list-topics *config*)))
  (ottla/add-topic! *config* "aaa" {:key-type :text :value-type :jsonb})
  (ottla/add-topic! *config* "zzz" {:key-type :bytea :value-type :bytea})
  (is (= [{:topic "aaa" :key-type :text :value-type :jsonb}
          {:topic "zzz" :key-type :bytea :value-type :bytea}]
         (ottla/list-topics *config*))))

(deftest test-ensure-topic
  (let [topic "theproblem"
        types  {:key-type :text :value-type :jsonb}
        expected (merge {:topic topic} types)]
    (is (= expected (ottla/ensure-topic *config* topic types)))
    (is (= expected (ottla/ensure-topic *config* topic types)))
    (is (thrown-with-msg? Exception #"definition differs"
                          (ottla/ensure-topic *config* topic {:key-type :jsonb})))))

(deftest test-append-with-topic-map
  (let [topic "mapped"
        topic-map (ottla/ensure-topic *config* topic {:key-type :text :value-type :text})
        rows #(mapv (juxt :key :value)
                    (pg/execute th/*conn*
                                (str "select key, value from " (:schema *config*)
                                     ".log__mapped order by eid")))]
    (is (= 1 (ottla/append! *config* topic-map [{:key "a" :value "1"}])))
    (is (= 2 (ottla/append-one! *config* (first (ottla/list-topics *config*))
                                {:key "b" :value "2"})))
    (test/testing "a :table-name in the map is ignored; the table comes from :topic"
      (is (= 3 (ottla/append-one! *config* (assoc topic-map :table-name "topics")
                                  {:key "c" :value "3"}))))
    (is (= [["a" "1"] ["b" "2"] ["c" "3"]] (rows)))
    (is (= [topic-map] (ottla/list-topics *config*)))))

(deftest add-topic-spec-test
  (ottla/with-connected-config [config {:conn-map th/conn-params
                                        :schema "spec_run"}]
    (pg/execute (:conn config) "drop schema if exists spec_run cascade")
    (ottla/init! config)
    (th/check-sym `ottla/add-topic! {:gen {:ottla/config #(gen/return config)}
                                     :clojure.spec.test.check/opts {:num-tests 3}})))
