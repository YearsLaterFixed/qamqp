#include <qamqpclient.h>
/* Copyright (C) 2026 Fabian Suhr (YearsLaterFixed).
 * Modified: 2026-12-08. SPDX-License-Identifier: LGPL-2.1-or-later */
#include <qamqpexchange.h>
#include <qamqpqueue.h>
#include <QCoreApplication>
#include <QDebug>

int main(int argc, char **argv)
{
    QCoreApplication application(argc, argv);
    if (argc != 2) {
        qCritical() << "Specify the independently expected release version";
        return 1;
    }
    const QString expected = QString::fromLatin1(argv[1]);
    QAmqpClient client;
    if (client.isConnected() || QString::fromLatin1(QAMQP_VERSION) != expected ||
        QAmqpClient::gitVersion() != expected) {
        qCritical() << "Header/runtime release mismatch:" << QAMQP_VERSION << QAmqpClient::gitVersion()
                    << "expected" << expected;
        return 1;
    }
    QAmqpQueue *queue = client.createQueue("installed-consumer");
    QAmqpExchange *exchange = client.createExchange("installed-consumer");
    if (!queue || !exchange) {
        qCritical() << "Installed channel creation failed";
        return 1;
    }
    const auto scheduled = QObject::connect(&client, &QAmqpClient::reconnectScheduled,
                                            &application, [](quint64, int) {});
    const auto started = QObject::connect(&client, &QAmqpClient::reconnectAttemptStarted,
                                          &application, [](quint64, int) {});
    const auto discarded = QObject::connect(queue, &QAmqpQueue::messageDiscarded,
                                            &application, [](qlonglong, QAmqpQueue::OverflowReason) {});
    if (!scheduled || !started || !discarded || client.isReconnectScheduled() ||
        client.scheduledReconnectDelay() != 0 || client.reconnectAttempt() != 0 ||
        client.reconnectAttemptCount() != 0 || client.writeQueueOverflowCount() != 0 ||
        client.writeQueueDiscardCount() != 0 || client.discardedWriteBytes() != 0 ||
        queue->discardedMessageCount() != 0) {
        qCritical() << "Installed diagnostics or signal connections failed";
        return 1;
    }
    for (QAmqpQueue::OverflowReason reason : {QAmqpQueue::NoOverflow,
         QAmqpQueue::MessageSizeLimitExceeded, QAmqpQueue::BufferedMessageCountLimitExceeded,
         QAmqpQueue::BufferedByteLimitExceeded}) {
        if (queue->discardedMessageCount(reason) != 0) {
            qCritical() << "Unexpected installed queue discard count";
            return 1;
        }
    }
    client.setMaxWriteQueueBytes(1);
    if (exchange->publish(QByteArray(), "route") != QAmqpExchange::RejectedLimit ||
        client.writeQueueOverflowCount() != 1 || client.bufferedWriteBytes() != 0) {
        qCritical() << "Installed write-pressure diagnostics failed";
        return 1;
    }
    qInfo() << "Installed additive-API consumer PASS:" << expected << "Qt" << qVersion();
    return 0;
}