/*
 * librdkafka - Apache Kafka C library
 *
 * Copyright (c) 2025, Confluent Inc.
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are met:
 *
 * 1. Redistributions of source code must retain the above copyright notice,
 *    this list of conditions and the following disclaimer.
 * 2. Redistributions in binary form must reproduce the above copyright notice,
 *    this list of conditions and the following disclaimer in the documentation
 *    and/or other materials provided with the distribution.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
 * AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT OWNER OR CONTRIBUTORS BE
 * LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR
 * CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF
 * SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
 * INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
 * CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE)
 * ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
 * POSSIBILITY OF SUCH DAMAGE.
 */

#include "test.h"
#include "rdkafka.h"
#include "../src/rdkafka_proto.h"

static rd_bool_t brokers_add_all_brokers_down_received = rd_false;

/**
 * @brief Error callback for the brokers_add test.
 *        It expects to receive an error indicating that all brokers are down
 *        or a transport error.
 */
static void brokers_add_all_brokers_down_received_error_cb(rd_kafka_t *rk,
                                                           int error,
                                                           const char *reason,
                                                           void *opaque) {
        TEST_SAY("Error callback received %d: %s\n", error, reason);
        TEST_ASSERT(error == RD_KAFKA_RESP_ERR__TRANSPORT ||
                    error == RD_KAFKA_RESP_ERR__ALL_BROKERS_DOWN);
        if (error == RD_KAFKA_RESP_ERR__ALL_BROKERS_DOWN) {
                brokers_add_all_brokers_down_received = rd_true;
        }
}

/**
 * @brief Verify the case where the client is re-bootstrapped after brokers were
 * added manually.
 */
static void do_test_rebootstrap_brokers_add(rd_kafka_type_t rk_type,
                                            char *bootstrap_servers) {
        rd_kafka_conf_t *conf;
        rd_kafka_t *rk;
        brokers_add_all_brokers_down_received = rd_false;

        SUB_TEST_QUICK("%s",
                       rk_type == RD_KAFKA_PRODUCER ? "producer" : "consumer");
        test_conf_init(&conf, NULL, 30);
        test_conf_set(conf, "bootstrap.servers", bootstrap_servers);
        rd_kafka_conf_set_error_cb(
            conf, brokers_add_all_brokers_down_received_error_cb);
        rk = test_create_handle(rk_type, conf);
        rd_kafka_brokers_add(rk, "localhost:9999");

        /* Await a ALL_BROKERS_DOWN error*/
        while (!brokers_add_all_brokers_down_received) {
                rd_kafka_poll(rk, 1000);
        }
        brokers_add_all_brokers_down_received = rd_false;
        rd_kafka_destroy(rk);
        SUB_TEST_PASS();
}

static rd_kafka_resp_err_t rebootstrap_produce_dr_err;
static rd_kafka_msg_status_t rebootstrap_produce_dr_status;
static int rebootstrap_produce_dr_cnt;

static void rebootstrap_produce_dr_msg_cb(rd_kafka_t *rk,
                                          const rd_kafka_message_t *rkmessage,
                                          void *opaque) {
        rebootstrap_produce_dr_err    = rkmessage->err;
        rebootstrap_produce_dr_status = rd_kafka_message_status(rkmessage);
        rebootstrap_produce_dr_cnt++;
        TEST_SAY("Delivery report: %s, status %d\n",
                 rd_kafka_err2name(rkmessage->err),
                 rebootstrap_produce_dr_status);
}

static int rebootstrap_produce_is_fatal_cb(rd_kafka_t *rk,
                                           rd_kafka_resp_err_t err,
                                           const char *reason) {
        /* The re-bootstrap sequence and the delayed responses
         * cause transient errors. */
        return 0;
}

/**
 * @brief A re-bootstrap sequence decommissions the brokers while a
 *        ProduceRequest is in flight: the request fails with
 *        `RD_KAFKA_RESP_ERR__DESTROY_BROKER`, but the broker may have
 *        appended the messages already, so they must be treated as possibly
 *        persisted and retried only within the `retries` budget.
 *        With `retries=0` the message must not be produced twice.
 */
static void do_test_rebootstrap_produce_no_retries_mock(void) {
        rd_kafka_mock_cluster_t *mcluster;
        const char *bootstraps;
        const char *topic = "rebootstrap_produce";
        rd_kafka_conf_t *conf;
        rd_kafka_t *rk;
        rd_kafka_topic_t *rkt;
        const struct rd_kafka_metadata *md = NULL;
        size_t cnt;
        int64_t low, high;
        int i;

        SUB_TEST_QUICK();

        test_curr->is_fatal_cb = rebootstrap_produce_is_fatal_cb;

        rebootstrap_produce_dr_err    = RD_KAFKA_RESP_ERR_NO_ERROR;
        rebootstrap_produce_dr_status = RD_KAFKA_MSG_STATUS_NOT_PERSISTED;
        rebootstrap_produce_dr_cnt    = 0;

        mcluster = test_mock_cluster_new(1, &bootstraps);
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(mcluster, topic, 1, 1));

        test_conf_init(&conf, NULL, 60);
        test_conf_set(conf, "bootstrap.servers", bootstraps);
        test_conf_set(conf, "enable.idempotence", "false");
        test_conf_set(conf, "retries", "0");
        test_conf_set(conf, "metadata.recovery.rebootstrap.trigger.ms",
                      "1000");
        rd_kafka_conf_set_dr_msg_cb(conf, rebootstrap_produce_dr_msg_cb);
        rk = test_create_handle(RD_KAFKA_PRODUCER, conf);

        /* Learn the partition leader first. */
        test_wait_topic_exists(rk, topic, 5000);

        /* The ProduceRequest is handled (the message is appended) but its
         * successful response is delayed, so that it's still in flight when
         * the re-bootstrap sequence starts. */
        TEST_CALL_ERR__(rd_kafka_mock_broker_push_request_error_rtts(
            mcluster, 1, RD_KAFKAP_Produce, 1, RD_KAFKA_RESP_ERR_NO_ERROR,
            5000));

        TEST_CALL_ERR__(rd_kafka_producev(rk, RD_KAFKA_V_TOPIC(topic),
                                          RD_KAFKA_V_VALUE("hi", 2),
                                          RD_KAFKA_V_END));

        /* Wait for the ProduceRequest to be received. */
        for (i = 0; i < 100; i++) {
                TEST_CALL_ERR__(rd_kafka_mock_broker_error_stack_cnt(
                    mcluster, 1, RD_KAFKAP_Produce, &cnt));
                if (cnt == 0)
                        break;
                rd_kafka_poll(rk, 100);
        }
        TEST_ASSERT(cnt == 0, "ProduceRequest was not received");

        /* The Metadata response is queued behind the delayed Produce
         * response on the same connection: no metadata is received for
         * longer than `metadata.recovery.rebootstrap.trigger.ms`, which
         * starts a re-bootstrap sequence decommissioning the broker. */
        rkt = test_create_producer_topic(rk, topic, NULL);
        rd_kafka_metadata(rk, 0, rkt, &md, 3000);
        if (md)
                rd_kafka_metadata_destroy(md);
        rd_kafka_topic_destroy(rkt);

        /* Wait for the delivery report. */
        rd_kafka_flush(rk, 30 * 1000);
        TEST_ASSERT(rebootstrap_produce_dr_cnt == 1,
                    "Expected one delivery report, got %d",
                    rebootstrap_produce_dr_cnt);

        TEST_CALL_ERR__(rd_kafka_query_watermark_offsets(rk, topic, 0, &low,
                                                         &high, 10 * 1000));
        TEST_SAY("Watermarks: low %" PRId64 ", high %" PRId64 "\n", low,
                 high);
        TEST_ASSERT(high == 1,
                    "Expected the message to be produced once with "
                    "retries=0, high watermark is %" PRId64
                    " (delivery report: %s)",
                    high, rd_kafka_err2name(rebootstrap_produce_dr_err));

        if (rebootstrap_produce_dr_err)
                TEST_ASSERT(rebootstrap_produce_dr_status !=
                                RD_KAFKA_MSG_STATUS_NOT_PERSISTED,
                            "Message failed with %s but is reported as "
                            "not persisted while it was appended",
                            rd_kafka_err2name(rebootstrap_produce_dr_err));

        rd_kafka_destroy(rk);
        test_mock_cluster_destroy(mcluster);

        test_curr->is_fatal_cb = NULL;

        SUB_TEST_PASS();
}

int main_0152_rebootstrap_local(int argc, char **argv) {
        rd_kafka_type_t rk_type;
        char *bootstrap_servers[] = {NULL, "", "localhost:9998"};
        for (rk_type = RD_KAFKA_PRODUCER; rk_type <= RD_KAFKA_CONSUMER;
             rk_type++) {
                size_t i;
                for (i = 0; i < RD_ARRAY_SIZE(bootstrap_servers); i++) {
                        do_test_rebootstrap_brokers_add(rk_type,
                                                        bootstrap_servers[i]);
                }
        }

        if (!test_needs_auth())
                do_test_rebootstrap_produce_no_retries_mock();

        return 0;
}
