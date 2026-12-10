#include <QtTest/QtTest>
/* Fork modifications Copyright (C) 2026 Fabian Suhr (YearsLaterFixed).
 * Modified: 2026-12-09. See LICENSING.md at repository root for inherited rights.
 * Fork/Contact: https://github.com/YearsLaterFixed/qamqp */
#include <QTcpServer>
#include <QTcpSocket>
#include <QSslSocket>
#include <QTimer>
#include <limits>

#include "qamqpchannel.h"
#include "qamqpchannel_p.h"
#include "qamqpclient.h"
#include "qamqpclient_p.h"
#include "qamqpexchange_p.h"
#include "qamqpqueue.h"
#include "qamqpqueue_p.h"

class TestChannel : public QAmqpChannel
{
    Q_OBJECT
public:
    TestChannel()
        : QAmqpChannel(new QAmqpChannelPrivate(this), 0)
    {
        Q_D(QAmqpChannel);
        d->channelNumber = 1;
    }

    void receiveMethod(const QAmqpMethodFrame &frame)
    {
        Q_D(QAmqpChannel);
        d->_q_method(frame);
    }

    void resetState()
    {
        Q_D(QAmqpChannel);
        d->resetInternalState();
    }

protected:
    virtual void channelOpened() {}
    virtual void channelClosed() {}
};

class tst_QAMQPFlow : public QObject
{
    Q_OBJECT
private Q_SLOTS:
    void serverInitiatedFlow();
    void channelCallbackDestruction_data();
    void channelCallbackDestruction();
    void clientCallbackDestruction_data();
    void clientCallbackDestruction();
    void brokerCloseReconnectPolicy_data();
    void brokerCloseReconnectPolicy();
    void reconnectFromBrokerDisconnectCallback();
    void channelCloseClearsPendingConsume();
    void publishDeferral_data();
    void publishDeferral();
    void pendingPublishAdmission();
    void deletingExchangeReleasesOnlyItsReservations();
    void cancellingDeferredPublishesIsScoped();
    void cancellingDeferredPublishesPreservesWriterBacklog();
    void queuedPublishUsesNegotiatedFrameSize();
    void conservativePublishReservations();
    void publishMetadataFrameLimits();
    void incomingFrameLimitIncludesOverhead();
    void deferredFramingFailureIsObservable();
    void immediateWriterFailureDoesNotRetainReservation();
    void silentPeerExpiresNegotiatedHeartbeat();
    void inboundTrafficKeepsHeartbeatAlive_data();
    void inboundTrafficKeepsHeartbeatAlive();
    void zeroHeartbeatDisablesWatchdog();
    void disconnectStopsHeartbeatTimers();
    void heartbeatTimeoutReconnectsOnce();
    void sustainedPublishPressure_data();
    void sustainedPublishPressure();
    void clientDestructionWithDeferredPublishes();
    void writeQueueReservation();
    void asynchronousWriteQueue();
    void controlFramesHaveIndependentBudget();
    void controlFramesRespectPublishSequence();
    void partialControlFrameCannotBeInterrupted();
    void controlReserveExhaustionIsObservable();
    void controlWriteTimeoutIsObservable();
    void saturatedBudgetAllowsStartupAndReconnect();
    void writeQueueDiscardOnDisconnect();
    void writerDiagnosticCounters_data();
    void writerDiagnosticCounters();
    void writerDiagnosticSaturation();
    void flowStateResetOnReconnect();
    void sixStreamControlledRecovery_data();
    void sixStreamControlledRecovery();
};

void tst_QAMQPFlow::serverInitiatedFlow()
{
    TestChannel channel;
    QSignalSpy paused(&channel, SIGNAL(paused()));
    QSignalSpy resumed(&channel, SIGNAL(resumed()));

    QAmqpMethodFrame pause(QAmqpFrame::Channel, QAmqpChannelPrivate::miFlow);
    pause.setChannel(channel.channelNumber());
    QByteArray pauseArguments;
    QDataStream pauseStream(&pauseArguments, QIODevice::WriteOnly);
    QAmqpFrame::writeAmqpField(pauseStream, QAmqpMetaType::ShortShortUint, 0);
    pause.setArguments(pauseArguments);
    channel.receiveMethod(pause);

    QVERIFY(!channel.isFlowActive());
    QCOMPARE(paused.count(), 1);
    QCOMPARE(resumed.count(), 0);

    QAmqpMethodFrame acknowledgement = QAmqpChannelPrivate::flowOkFrame(channel.channelNumber(), false);
    QCOMPARE(acknowledgement.methodClass(), QAmqpFrame::Channel);
    QCOMPARE(acknowledgement.id(), qint16(QAmqpChannelPrivate::miFlowOk));
    QCOMPARE(acknowledgement.channel(), quint16(channel.channelNumber()));
    QByteArray acknowledgementArguments = acknowledgement.arguments();
    QDataStream acknowledgementStream(&acknowledgementArguments, QIODevice::ReadOnly);
    QCOMPARE(QAmqpFrame::readAmqpField(acknowledgementStream, QAmqpMetaType::Boolean).toBool(), false);

    QAmqpMethodFrame resume(QAmqpFrame::Channel, QAmqpChannelPrivate::miFlow);
    resume.setChannel(channel.channelNumber());
    QByteArray resumeArguments;
    QDataStream resumeStream(&resumeArguments, QIODevice::WriteOnly);
    QAmqpFrame::writeAmqpField(resumeStream, QAmqpMetaType::ShortShortUint, 1);
    resume.setArguments(resumeArguments);
    channel.receiveMethod(resume);

    QVERIFY(channel.isFlowActive());
    QCOMPARE(paused.count(), 1);
    QCOMPARE(resumed.count(), 1);
}

static QAmqpMethodFrame flowFrame(quint16 channelNumber, bool active)
{
    QAmqpMethodFrame frame(QAmqpFrame::Channel, QAmqpChannelPrivate::miFlow);
    frame.setChannel(channelNumber);

    QByteArray arguments;
    QDataStream stream(&arguments, QIODevice::WriteOnly);
    QAmqpFrame::writeAmqpField(stream, QAmqpMetaType::ShortShortUint, active ? 1 : 0);
    frame.setArguments(arguments);
    return frame;
}

void tst_QAMQPFlow::publishDeferral_data()
{
    QTest::addColumn<bool>("channelOpened");
    QTest::addColumn<bool>("flowActive");
    QTest::addColumn<bool>("deferred");

    QTest::newRow("open-and-active") << true << true << false;
    QTest::newRow("open-but-paused") << true << false << true;
    QTest::newRow("not-open-active") << false << true << true;
    QTest::newRow("not-open-paused") << false << false << true;
}

void tst_QAMQPFlow::publishDeferral()
{
    QFETCH(bool, channelOpened);
    QFETCH(bool, flowActive);
    QFETCH(bool, deferred);

    QCOMPARE(QAmqpExchangePrivate::shouldDeferPublish(channelOpened, flowActive), deferred);
}

void tst_QAMQPFlow::pendingPublishAdmission()
{
    QAmqpClient client;
    QAmqpExchange *exchange = client.createExchange("pending-publish-test");
    QVERIFY(exchange);

    for (int i = 0; i < 1000; ++i) {
        QCOMPARE(exchange->publish(QByteArray("m"), "routing-key", "text/plain"),
                 QAmqpExchange::Queued);
    }
    QCOMPARE(exchange->publish(QByteArray("overflow"), "routing-key", "text/plain"),
             QAmqpExchange::RejectedLimit);

    QAmqpClient smallBudgetClient;
    smallBudgetClient.setMaxWriteQueueBytes(1);
    QAmqpExchange *oversized = smallBudgetClient.createExchange("small-write-budget");
    QVERIFY(oversized);
    QCOMPARE(oversized->publish(QByteArray("m"), "routing-key", "text/plain"),
             QAmqpExchange::RejectedLimit);

    QAmqpClient sharedBudgetClient;
    QAmqpExchange *first = sharedBudgetClient.createExchange("shared-budget-first");
    QAmqpExchange *second = sharedBudgetClient.createExchange("shared-budget-second");
    QVERIFY(first);
    QVERIFY(second);
    QCOMPARE(first->publish(QByteArray("m"), "routing-key", "text/plain"),
             QAmqpExchange::Queued);
    const qlonglong firstReservation = sharedBudgetClient.bufferedWriteBytes();
    QVERIFY(firstReservation > 0);
    sharedBudgetClient.setMaxWriteQueueBytes(firstReservation);
    QCOMPARE(second->publish(QByteArray("m"), "routing-key", "text/plain"),
             QAmqpExchange::RejectedLimit);
    QCOMPARE(sharedBudgetClient.bufferedWriteBytes(), firstReservation);
}

void tst_QAMQPFlow::deletingExchangeReleasesOnlyItsReservations()
{
    QAmqpClient client;
    QAmqpExchange *retained = client.createExchange("retained");
    QCOMPARE(retained->publish("retained payload", "route"), QAmqpExchange::Queued);
    const qlonglong retainedBytes = client.bufferedWriteBytes();
    QVERIFY(retainedBytes > 0);

    for (int iteration = 0; iteration < 32; ++iteration) {
        QAmqpExchange *exchange = client.createExchange("disposable");
        QVERIFY(exchange);
        QCOMPARE(exchange->publish("queued payload", "route"), QAmqpExchange::Queued);
        QVERIFY(client.bufferedWriteBytes() > retainedBytes);
        client.setMaxWriteQueueBytes(client.bufferedWriteBytes());
        delete exchange;
        QCOMPARE(client.bufferedWriteBytes(), retainedBytes);
    }
    delete retained;
    QCOMPARE(client.bufferedWriteBytes(), qlonglong(0));
}

void tst_QAMQPFlow::cancellingDeferredPublishesIsScoped()
{
    QAmqpClient client;
    QAmqpExchange *retained = client.createExchange("retained");
    QCOMPARE(retained->publish("retained payload", "route"), QAmqpExchange::Queued);
    const qlonglong retainedBytes = client.bufferedWriteBytes();
    QAmqpExchange *exchange = client.createExchange("cancelled");
    QSignalSpy cancelled(exchange, &QAmqpExchange::pendingPublishesCancelled);

    for (int iteration = 0; iteration < 32; ++iteration) {
        QCOMPARE(exchange->publish("first payload", "route"), QAmqpExchange::Queued);
        QCOMPARE(exchange->publish("second payload", "route"), QAmqpExchange::Queued);
        const qlonglong cancelledBytes = client.bufferedWriteBytes() - retainedBytes;
        QVERIFY(cancelledBytes > 0);
        client.setMaxWriteQueueBytes(client.bufferedWriteBytes());
        QCOMPARE(exchange->cancelPendingPublishes(), 2);
        QCOMPARE(cancelled.count(), iteration + 1);
        QCOMPARE(cancelled.last().at(0).toInt(), 2);
        QCOMPARE(cancelled.last().at(1).toLongLong(), cancelledBytes);
        QCOMPARE(client.bufferedWriteBytes(), retainedBytes);
        QCOMPARE(exchange->cancelPendingPublishes(), 0);
        QCOMPARE(cancelled.count(), iteration + 1);
        QCOMPARE(client.bufferedWriteBytes(), retainedBytes);
    }
    delete exchange;
    QCOMPARE(client.bufferedWriteBytes(), retainedBytes);
    delete retained;
    QCOMPARE(client.bufferedWriteBytes(), qlonglong(0));
}

void tst_QAMQPFlow::clientDestructionWithDeferredPublishes()
{
    QAmqpClient *client = new QAmqpClient;
    QPointer<QAmqpExchange> exchange = client->createExchange("queued-at-destruction");
    QCOMPARE(exchange->publish("queued payload", "route"), QAmqpExchange::Queued);
    QVERIFY(client->bufferedWriteBytes() > 0);
    delete client;
    QVERIFY(exchange.isNull());
}

void tst_QAMQPFlow::writeQueueReservation()
{
    QCOMPARE(QAmqpClientPrivate::canReserveWriteBytes(0, 0, 10), true);
    QCOMPARE(QAmqpClientPrivate::canReserveWriteBytes(6, 4, 10), true);
    QCOMPARE(QAmqpClientPrivate::canReserveWriteBytes(6, 5, 10), false);
    QCOMPARE(QAmqpClientPrivate::canReserveWriteBytes(11, 0, 10), false);
    QCOMPARE(QAmqpClientPrivate::canReserveWriteBytes(0, -1, 10), false);
    QCOMPARE(QAmqpClientPrivate::canReserveWriteBytes(0, 1, 0), false);
}

void tst_QAMQPFlow::asynchronousWriteQueue()
{
    int argc = 0;
    char *argv[] = {nullptr};
    QCoreApplication app(argc, argv);
    QTcpServer server;
    QVERIFY(server.listen(QHostAddress::LocalHost, 0));

    QAmqpClient client;
    QAmqpClientPrivate writer(&client);
    writer.socket = new QSslSocket(&client);
    writer.maxWriteQueueBytes = 3;
    QObject::connect(writer.socket, &QIODevice::bytesWritten, &client,
                     [&writer](qint64 bytes) { writer._q_bytesWritten(bytes); });
    QSignalSpy overflow(&client, &QAmqpClient::writeQueueOverflow);
    QSignalSpy connected(writer.socket, &QAbstractSocket::connected);

    writer.socket->connectToHost(QHostAddress::LocalHost, server.serverPort());
    QVERIFY(connected.wait(1000));
    QTRY_VERIFY(server.hasPendingConnections());
    QTcpSocket *peer = server.nextPendingConnection();
    QVERIFY(peer);

    QVERIFY(!writer.sendFrameBatch(QByteArray("four")));
    QCOMPARE(overflow.count(), 1);
    QCOMPARE(writer.bufferedWriteBytes, qint64(0));

    QVERIFY(writer.sendFrameBatch(QByteArray("abc")));
    QTRY_COMPARE(peer->bytesAvailable(), qint64(3));
    QCOMPARE(peer->readAll(), QByteArray("abc"));
    QTRY_COMPARE(writer.bufferedWriteBytes, qint64(0));
}

void tst_QAMQPFlow::controlFramesHaveIndependentBudget()
{
    int argc = 0;
    char *argv[] = {nullptr};
    QCoreApplication app(argc, argv);
    QTcpServer server;
    QVERIFY(server.listen(QHostAddress::LocalHost, 0));

    QAmqpClient client;
    QAmqpClientPrivate writer(&client);
    writer.socket = new QSslSocket(&client);
    writer.maxWriteQueueBytes = 1;
    QObject::connect(writer.socket, &QIODevice::bytesWritten, &client,
                     [&writer](qint64 bytes) { writer._q_bytesWritten(bytes); });
    QSignalSpy connected(writer.socket, &QAbstractSocket::connected);
    writer.socket->connectToHost(QHostAddress::LocalHost, server.serverPort());
    QVERIFY(connected.wait(1000));
    QTRY_VERIFY(server.hasPendingConnections());
    QTcpSocket *peer = server.nextPendingConnection();
    QVERIFY(peer);

    QVERIFY(writer.reserveWriteBytes(1));
    QAmqpHeartbeatFrame heartbeat;
    QVERIFY(writer.sendFrame(heartbeat));
    QTRY_COMPARE(peer->bytesAvailable(), qint64(8));
    QCOMPARE(peer->readAll().toHex(), QByteArray("08000000000000ce"));
    QCOMPARE(writer.bufferedWriteBytes, qint64(1));
    QVERIFY(!writer.sendFrameBatch(QByteArray("x")));

    writer.releaseWriteBytes(1);
    QVERIFY(writer.sendFrameBatch(QByteArray("x")));
    QTRY_COMPARE(peer->bytesAvailable(), qint64(1));
    QCOMPARE(peer->readAll(), QByteArray("x"));
    QTRY_COMPARE(writer.bufferedWriteBytes, qint64(0));
}

class PartialWriteSocket : public QSslSocket
{
public:
    explicit PartialWriteSocket(QObject *parent) : QSslSocket(parent), maximumWriteSize(4093) {}
    qint64 maximumWriteSize;

protected:
    qint64 writeData(const char *data, qint64 bytes) override
    {
        if (maximumWriteSize < 0)
            return -1;
        return maximumWriteSize ? QSslSocket::writeData(data, qMin(bytes, maximumWriteSize)) : 0;
    }
};

class ControlTestClient : public QAmqpClient
{
public:
    QAmqpClientPrivate *state() { return d_func(); }
};

static QTcpSocket *connectControlWriter(ControlTestClient &client, QTcpServer &server,
                                       bool protocol = false)
{
    if (!server.isListening() && !server.listen(QHostAddress::LocalHost, 0))
        return nullptr;
    QAmqpClientPrivate *writer = client.state();
    delete writer->socket;
    writer->socket = new PartialWriteSocket(&client);
    QObject::connect(writer->socket, &QIODevice::bytesWritten, &client,
                     [writer](qint64 bytes) { writer->_q_bytesWritten(bytes); });
    QObject::connect(writer->socket, &QAbstractSocket::disconnected, &client,
                     [writer] { writer->_q_socketDisconnected(); });
    if (protocol) {
        QObject::connect(writer->socket, &QAbstractSocket::connected, &client,
                         [writer] { writer->_q_socketConnected(); });
        QObject::connect(writer->socket, &QIODevice::readyRead, &client,
                         [writer] { writer->_q_readyRead(); });
#if QT_VERSION >= 0x060000
        QObject::connect(writer->socket, &QAbstractSocket::errorOccurred, &client,
#else
        QObject::connect(writer->socket, QOverload<QAbstractSocket::SocketError>::of(&QAbstractSocket::error), &client,
#endif
                         [writer](QAbstractSocket::SocketError error) { writer->_q_socketError(error); });
    }
    writer->socket->connectToHost(QHostAddress::LocalHost, server.serverPort());
    if (!writer->socket->waitForConnected(1000))
        return nullptr;
    if (!server.hasPendingConnections() && !server.waitForNewConnection(1000))
        return nullptr;
    return server.nextPendingConnection();
}

static QByteArray encodeFrame(const QAmqpFrame &frame)
{
    QByteArray bytes;
    QDataStream stream(&bytes, QIODevice::WriteOnly);
    stream << frame;
    return bytes;
}

void tst_QAMQPFlow::channelCallbackDestruction_data()
{
    QTest::addColumn<QString>("notification");
    QTest::addColumn<bool>("exchange");
    QTest::addColumn<int>("action");
    const QStringList notifications = {
        "opened", "flow-changed", "paused", "resumed", "error", "closed", "close-ok"
    };
    const QStringList actions = {"delete-channel", "delete-client", "keep-alive"};
    for (const QString &notification : notifications) {
        for (bool exchange : {false, true}) {
            for (int action = 0; action < actions.size(); ++action) {
                const QByteArray name = (notification + (exchange ? "-exchange-" : "-queue-")
                                         + actions[action]).toLatin1();
                QTest::newRow(name.constData()) << notification << exchange << action;
            }
        }
    }
    QTest::newRow("opened-queue-deleteLater-channel") << QString("opened") << false << 3;
    QTest::newRow("opened-exchange-deleteLater-client") << QString("opened") << true << 4;
}

void tst_QAMQPFlow::channelCallbackDestruction()
{
    QFETCH(QString, notification);
    QFETCH(bool, exchange);
    QFETCH(int, action);
    int argc = 0;
    char *argv[] = {nullptr};
    QCoreApplication app(argc, argv);
    QObject owner;
    QPointer<ControlTestClient> client = new ControlTestClient;
    client->setParent(&owner);
    QPointer<QAmqpChannel> channel;
    if (exchange)
        channel = client->createExchange("callback-channel");
    else
        channel = client->createQueue("callback-channel");
    QVERIFY(channel);
    const quint16 number = channel->channelNumber();
    const auto handlers = client->state()->methodHandlersByChannel.value(number);
    QCOMPARE(handlers.size(), 1);
    auto *state = dynamic_cast<QAmqpChannelPrivate *>(handlers.first());
    QVERIFY(state);
    state->opened = notification != "opened";
    state->flowActive = notification != "resumed";
    QStringList events;
    int callbacks = 0;
    const QString trigger = notification == "close-ok" ? "closed" : notification;
    const auto notify = [&](const QString &event) {
        events.append(event);
        if (event != trigger)
            return;
        ++callbacks;
        if (action == 2)
            return;
        QObject *victim = action == 1 || action == 4
            ? static_cast<QObject *>(client.data()) : channel.data();
        if (action >= 3)
            victim->deleteLater();
        else
            delete victim;
    };
    QObject::connect(channel, &QAmqpChannel::opened, &owner, [&] { notify("opened"); });
    QObject::connect(channel, &QAmqpChannel::closed, &owner, [&] { notify("closed"); });
    QObject::connect(channel, &QAmqpChannel::flowActiveChanged, &owner,
                     [&](bool) { notify("flow-changed"); });
    QObject::connect(channel, &QAmqpChannel::paused, &owner, [&] { notify("paused"); });
    QObject::connect(channel, &QAmqpChannel::resumed, &owner, [&] { notify("resumed"); });
    QObject::connect(channel, QOverload<QAMQP::Error>::of(&QAmqpChannel::error), &owner,
                     [&](QAMQP::Error) { notify("error"); });
    const qint16 method = notification == "opened" ? QAmqpChannelPrivate::miOpenOk
        : notification == "flow-changed" || notification == "paused" || notification == "resumed"
            ? QAmqpChannelPrivate::miFlow
            : notification == "close-ok" ? QAmqpChannelPrivate::miCloseOk
                                         : QAmqpChannelPrivate::miClose;
    QAmqpMethodFrame frame(QAmqpFrame::Channel, method);
    frame.setChannel(number);
    QByteArray arguments;
    QDataStream out(&arguments, QIODevice::WriteOnly);
    QStringList expected;
    if (notification == "opened") {
        QAmqpFrame::writeAmqpField(out, QAmqpMetaType::LongString, QString());
        expected << "opened";
    } else if (notification == "flow-changed" || notification == "paused" ||
               notification == "resumed") {
        out << quint8(notification == "resumed" ? 1 : 0);
        expected << "flow-changed" << (notification == "resumed" ? "resumed" : "paused");
    } else {
        if (notification != "close-ok") {
            out << quint16(notification == "error" ? QAMQP::AccessRefusedError : 200);
            QAmqpFrame::writeAmqpField(out, QAmqpMetaType::ShortString, "test close");
            out << quint16(0) << quint16(0);
        }
        if (notification == "error" || notification == "closed")
            expected << "error";
        expected << "closed";
    }
    frame.setArguments(arguments, out.status());
    state->_q_method(frame);
    QCOMPARE(callbacks, 1);
    if (action <= 1)
        expected = expected.mid(0, expected.indexOf(trigger) + 1);
    QCOMPARE(events, expected);
    if (action >= 3) {
        QVERIFY(channel);
        QVERIFY(client);
        QCoreApplication::sendPostedEvents(nullptr, QEvent::DeferredDelete);
    }
    if (action == 1 || action == 4) {
        QVERIFY(client.isNull());
        QVERIFY(channel.isNull());
    } else if (action == 2) {
        QVERIFY(channel);
        QCOMPARE(channel->isOpen(), notification != "error" &&
                 notification != "closed" && notification != "close-ok");
    } else {
        QVERIFY(channel.isNull());
        QVERIFY(client->state()->methodHandlersByChannel.value(number).isEmpty());
        QVERIFY(client->state()->contentHandlerByChannel.value(number).isEmpty());
        QVERIFY(client->state()->bodyHandlersByChannel.value(number).isEmpty());
        QVERIFY(!client->state()->queues.contains("callback-channel"));
        QVERIFY(!client->state()->exchanges.contains("callback-channel"));
    }
    delete client.data();
}

void tst_QAMQPFlow::clientCallbackDestruction_data()
{
    QTest::addColumn<QString>("scenario");
    QTest::addColumn<int>("action");
    const QStringList scenarios = {
        "writer-discard", "socket-error", "control-failure", "connection-error",
        "connection-disconnected", "forced-close", "peer-disconnect", "enqueue-failure",
        "bytes-written-failure"
    };
    for (const QString &scenario : scenarios) {
        QTest::newRow((scenario + "-delete-client").toLatin1().constData()) << scenario << 0;
        QTest::newRow((scenario + "-keep-alive").toLatin1().constData()) << scenario << 1;
    }
    QTest::newRow("writer-discard-deleteLater") << QString("writer-discard") << 2;
    QTest::newRow("control-failure-deleteLater") << QString("control-failure") << 2;
    QTest::newRow("reconnect-writer-discard") << QString("reconnect-discard") << 0;
}

void tst_QAMQPFlow::clientCallbackDestruction()
{
    QFETCH(QString, scenario);
    QFETCH(int, action);
    int argc = 0;
    char *argv[] = {nullptr};
    QCoreApplication app(argc, argv);
    QObject owner;
    QPointer<ControlTestClient> client = new ControlTestClient;
    client->setParent(&owner);
    QPointer<QAmqpQueue> queue = client->createQueue("callback-queue");
    QPointer<QAmqpExchange> exchange = client->createExchange("callback-exchange");
    QVERIFY(queue);
    QVERIFY(exchange);
    QTcpServer server;
    auto *peer = connectControlWriter(*client, server);
    QVERIFY(peer);
    auto *state = client->state();
    QPointer<PartialWriteSocket> socket = static_cast<PartialWriteSocket *>(state->socket);
    const bool discards = scenario == "writer-discard" || scenario == "socket-error" ||
                          scenario == "control-failure" || scenario == "reconnect-discard";
    if (discards) {
        state->bufferedWriteBytes = 64;
        state->socketPendingBytes = 64;
    }
    if (scenario == "bytes-written-failure") {
        socket->maximumWriteSize = 0;
        QVERIFY(state->sendFrame(QAmqpHeartbeatFrame()));
    }
    if (scenario == "enqueue-failure" || scenario == "bytes-written-failure")
        socket->maximumWriteSize = -1;
    if (scenario == "reconnect-discard")
        socket->maximumWriteSize = 0;
    const QString trigger = discards ? "discard"
        : scenario == "connection-disconnected" || scenario == "forced-close" ||
          scenario == "peer-disconnect"
            ? "disconnected" : "error";
    QStringList events;
    int callbacks = 0;
    const auto notify = [&](const QString &event) {
        events.append(event);
        if (event != trigger)
            return;
        ++callbacks;
        if (action == 0)
            delete client.data();
        else if (action == 2)
            client->deleteLater();
    };
    QObject::connect(client, &QAmqpClient::writeQueueDiscarded, &owner, [&](qlonglong bytes) {
        QCOMPARE(bytes, qlonglong(64));
        QCOMPARE(client->writeQueueDiscardCount(), quint64(1));
        QCOMPARE(client->discardedWriteBytes(), quint64(64));
        notify("discard");
    });
    QObject::connect(client, &QAmqpClient::disconnected, &owner, [&] { notify("disconnected"); });
    QObject::connect(client, QOverload<QAMQP::Error>::of(&QAmqpClient::error), &owner,
                     [&](QAMQP::Error) { notify("error"); });
    QStringList expected;
    if (scenario == "writer-discard") {
        expected << "discard" << "disconnected";
        state->_q_socketDisconnected();
    } else if (scenario == "socket-error") {
        expected << "discard" << "disconnected";
        state->_q_socketError(QAbstractSocket::RemoteHostClosedError);
    } else if (scenario == "control-failure") {
        expected << "discard" << "disconnected" << "error";
        state->failControlWrite("test control failure");
    } else if (scenario == "reconnect-discard") {
        expected << "discard";
        state->_q_connect();
    } else if (scenario == "peer-disconnect") {
        expected << "disconnected";
        peer->disconnectFromHost();
        QTRY_COMPARE(callbacks, 1);
    } else if (scenario == "enqueue-failure" || scenario == "bytes-written-failure") {
        expected << "disconnected" << "error";
        if (scenario == "enqueue-failure")
            QVERIFY(!state->sendFrame(QAmqpHeartbeatFrame()));
        else
            state->_q_bytesWritten(0);
    } else {
        const quint16 code = scenario == "connection-error" ? QAMQP::AccessRefusedError
            : scenario == "forced-close" ? QAMQP::ConnectionForcedError : 200;
        QAmqpMethodFrame close(QAmqpFrame::Connection, QAmqpClientPrivate::miClose);
        QByteArray arguments;
        QDataStream out(&arguments, QIODevice::WriteOnly);
        out << code;
        QAmqpFrame::writeAmqpField(out, QAmqpMetaType::ShortString, "test close");
        out << quint16(0) << quint16(0);
        close.setArguments(arguments, out.status());
        expected << "error";
        expected << "disconnected";
        state->close(close);
        if (client && action != 0)
            QTRY_COMPARE(socket->state(), QAbstractSocket::UnconnectedState);
        else if (client && trigger == "disconnected")
            QTRY_COMPARE(callbacks, 1);
    }
    if (action == 0)
        expected = expected.mid(0, expected.indexOf(trigger) + 1);
    QCOMPARE(events, expected);
    QCOMPARE(callbacks, action == 0 ? 1 : expected.count(trigger));
    if (action == 2) {
        QVERIFY(client);
        QCoreApplication::sendPostedEvents(nullptr, QEvent::DeferredDelete);
    }
    if (action != 1) {
        QVERIFY(client.isNull());
        QVERIFY(queue.isNull());
        QVERIFY(exchange.isNull());
        QCoreApplication::sendPostedEvents(nullptr, QEvent::DeferredDelete);
        QVERIFY(socket.isNull());
    } else {
        QVERIFY(client);
        QVERIFY(socket);
        QCOMPARE(socket->parent(), static_cast<QObject *>(client.data()));
        QCOMPARE(client->bufferedWriteBytes(), qlonglong(0));
    }
    delete client.data();
}

void tst_QAMQPFlow::brokerCloseReconnectPolicy_data()
{
    QTest::addColumn<int>("code");
    QTest::addColumn<bool>("retry");
    QTest::newRow("forced") << int(QAMQP::ConnectionForcedError) << true;
    QTest::newRow("command-invalid") << int(QAMQP::CommandInvalidError) << false;
}

void tst_QAMQPFlow::brokerCloseReconnectPolicy()
{
    QFETCH(int, code);
    QFETCH(bool, retry);
    int argc = 0;
    char *argv[] = {nullptr};
    QCoreApplication app(argc, argv);
    QTcpServer server;
    ControlTestClient client;
    QVERIFY(connectControlWriter(client, server));
    client.setAutoReconnect(true, 60000);
    QSignalSpy disconnected(&client, &QAmqpClient::disconnected);

    QAmqpMethodFrame close(QAmqpFrame::Connection, QAmqpClientPrivate::miClose);
    QByteArray arguments;
    QDataStream out(&arguments, QIODevice::WriteOnly);
    out << quint16(code);
    QAmqpFrame::writeAmqpField(out, QAmqpMetaType::ShortString, "test close");
    out << quint16(0) << quint16(0);
    close.setArguments(arguments, out.status());
    client.state()->close(close);
    QTRY_COMPARE(client.state()->socket->state(), QAbstractSocket::UnconnectedState);
    QCOMPARE(disconnected.count(), 1);
    QCOMPARE(client.isReconnectScheduled(), retry);
    client.setAutoReconnect(false);
}

void tst_QAMQPFlow::reconnectFromBrokerDisconnectCallback()
{
    int argc = 0;
    char *argv[] = {nullptr};
    QCoreApplication app(argc, argv);
    QTcpServer server;
    ControlTestClient client;
    QVERIFY(connectControlWriter(client, server, true));
    client.setHost("127.0.0.1");
    client.setPort(server.serverPort());
    QSignalSpy disconnected(&client, &QAmqpClient::disconnected);
    const QMetaObject::Connection reconnect =
        QObject::connect(&client, &QAmqpClient::disconnected, &client, [&client] {
            QTimer::singleShot(0, &client, [&client] { client.connectToHost(); });
        });

    QAmqpMethodFrame close(QAmqpFrame::Connection, QAmqpClientPrivate::miClose);
    QByteArray arguments;
    QDataStream out(&arguments, QIODevice::WriteOnly);
    out << quint16(QAMQP::CommandInvalidError);
    QAmqpFrame::writeAmqpField(out, QAmqpMetaType::ShortString, "test close");
    out << quint16(0) << quint16(0);
    close.setArguments(arguments, out.status());
    client.state()->close(close);
    QTRY_VERIFY(server.hasPendingConnections());
    QTRY_COMPARE(client.state()->socket->state(), QAbstractSocket::ConnectedState);
    QCOMPARE(disconnected.count(), 1);
    QObject::disconnect(reconnect);
    client.abort();
    QTRY_COMPARE(disconnected.count(), 2);
}

void tst_QAMQPFlow::channelCloseClearsPendingConsume()
{
    int argc = 0;
    char *argv[] = {nullptr};
    QCoreApplication app(argc, argv);
    QTcpServer server;
    ControlTestClient client;
    QVERIFY(connectControlWriter(client, server));
    QAmqpQueue *queue = client.createQueue("pending-consume");
    const auto handlers = client.state()->methodHandlersByChannel.value(queue->channelNumber());
    QCOMPARE(handlers.size(), 1);
    QAmqpQueuePrivate *state = dynamic_cast<QAmqpQueuePrivate *>(handlers.first());
    QVERIFY(state);
    state->opened = true;
    QVERIFY(queue->consume());
    QVERIFY(!queue->consume());

    QSignalSpy closed(queue, &QAmqpQueue::closed);
    state->closeOk(QAmqpMethodFrame(QAmqpFrame::Channel, QAmqpChannelPrivate::miCloseOk));
    QCOMPARE(closed.count(), 1);
    QVERIFY(!queue->isOpen());
    state->opened = true;
    QVERIFY(queue->consume());
}

void tst_QAMQPFlow::cancellingDeferredPublishesPreservesWriterBacklog()
{
    int argc = 0;
    char *argv[] = {nullptr};
    QCoreApplication app(argc, argv);
    QTcpServer server;
    ControlTestClient client;
    QAmqpClientPrivate &writer = *client.state();
    QAmqpExchange *exchange = client.createExchange("mixed-backlog");
    QAmqpExchange *retained = client.createExchange("retained-backlog");
    QCOMPARE(retained->publish("retained payload", "route"), QAmqpExchange::Queued);
    const qlonglong retainedBytes = client.bufferedWriteBytes();
    QTcpSocket *peer = connectControlWriter(client, server);
    QVERIFY(peer);
    PartialWriteSocket *socket = static_cast<PartialWriteSocket *>(writer.socket);
    writer.connected = true;
    QAmqpExchangePrivate *exchangeState = dynamic_cast<QAmqpExchangePrivate *>(
        writer.methodHandlersByChannel.value(exchange->channelNumber()).first());
    QVERIFY(exchangeState);
    exchangeState->opened = true;
    QCOMPARE(exchange->publish(QByteArray(128 * 1024, 'p'), "route", "application/octet-stream"),
             QAmqpExchange::AcceptedForWrite);
    QCOMPARE(writer.pendingWrites.size(), 1);
    QVERIFY(!writer.inFlightWrites.isEmpty());
    QVERIFY(writer.socket->bytesToWrite() > 0);
    const QByteArray expected = writer.pendingWrites.head().data;
    const qlonglong admittedBytes = writer.socketPendingBytes;
    QVERIFY(admittedBytes > 0);

    exchangeState->opened = false;
    QCOMPARE(exchange->publish("cancelled payload", "route"), QAmqpExchange::Queued);
    const qlonglong totalReservedBytes = client.bufferedWriteBytes();
    QVERIFY(totalReservedBytes > retainedBytes + admittedBytes);
    exchangeState->resetInternalState();
    exchangeState->resetInternalState();
    QCOMPARE(client.bufferedWriteBytes(), totalReservedBytes);
    QSignalSpy cancelled(exchange, &QAmqpExchange::pendingPublishesCancelled);
    QCOMPARE(exchange->cancelPendingPublishes(), 1);
    QCOMPARE(cancelled.count(), 1);
    QCOMPARE(cancelled.first().at(1).toLongLong(), totalReservedBytes - retainedBytes - admittedBytes);
    QCOMPARE(exchangeState->pendingPublishBytes, qint64(0));
    QVERIFY(exchangeState->pendingPublishes.isEmpty());
    QCOMPARE(writer.socketPendingBytes, admittedBytes);
    QCOMPARE(client.bufferedWriteBytes(), retainedBytes + admittedBytes);
    QCOMPARE(writer.pendingWrites.size(), 1);
    QCOMPARE(exchange->cancelPendingPublishes(), 0);
    delete exchange;
    QCOMPARE(client.bufferedWriteBytes(), retainedBytes + admittedBytes);

    socket->maximumWriteSize = 4093;
    writer.flushPendingWrites();
    QTRY_COMPARE(peer->bytesAvailable(), qint64(expected.size()));
    QCOMPARE(peer->readAll(), expected);
    QTRY_COMPARE(writer.socketPendingBytes, qint64(0));
    QTRY_COMPARE(client.bufferedWriteBytes(), retainedBytes);
    delete retained;
    QCOMPARE(client.bufferedWriteBytes(), qlonglong(0));
    QCOMPARE(client.writeQueueDiscardCount(), quint64(0));
    QCOMPARE(client.discardedWriteBytes(), quint64(0));
}

void tst_QAMQPFlow::queuedPublishUsesNegotiatedFrameSize()
{
    int argc = 0;
    char *argv[] = {nullptr};
    QCoreApplication app(argc, argv);
    QTcpServer server;
    ControlTestClient client;
    QAmqpClientPrivate &writer = *client.state();
    QAmqpExchange *exchange = client.createExchange("reframed-publish");
    QAmqpExchangePrivate *exchangeState = dynamic_cast<QAmqpExchangePrivate *>(
        writer.methodHandlersByChannel.value(exchange->channelNumber()).first());
    QVERIFY(exchangeState);
    QSignalSpy failures(exchange, &QAmqpExchange::publishFailed);
    QSignalSpy rejected(exchange, &QAmqpExchange::publishRejected);
    for (int attempt = 0; attempt < 3; ++attempt) {
        writer.frameMax = 65536;
        const QByteArray firstPayload(20000, char('a' + attempt));
        const QByteArray secondPayload(7000, char('x' + attempt));
        QCOMPARE(exchange->publish(firstPayload, "route", "application/octet-stream"), QAmqpExchange::Queued);
        QCOMPARE(exchange->publish(secondPayload, "route", "application/octet-stream"), QAmqpExchange::Queued);
        const qlonglong reservedBytes = client.bufferedWriteBytes();
        client.setMaxWriteQueueBytes(reservedBytes);
        QTcpSocket *peer = connectControlWriter(client, server);
        QVERIFY(peer);
        if (attempt == 1) {
            peer->abort();
            QTRY_COMPARE(writer.socket->state(), QAbstractSocket::UnconnectedState);
            QCOMPARE(client.bufferedWriteBytes(), reservedBytes);
            QCOMPARE(exchangeState->pendingPublishes.size(), 2);
            peer = connectControlWriter(client, server);
            QVERIFY(peer);
        }
        writer.connected = true;
        writer.frameMax = attempt == 2 ? 8192 : 4096;
        const qint64 expectedBytes =
            exchangeState->serializePublish(exchangeState->pendingPublishes.at(0), writer.frameMax).size() +
            exchangeState->serializePublish(exchangeState->pendingPublishes.at(1), writer.frameMax).size();
        exchangeState->opened = true;
        exchangeState->flushPendingPublishes();
        QCOMPARE(exchangeState->pendingPublishBytes, qint64(0));
        QVERIFY(exchangeState->pendingPublishes.isEmpty());
        QTRY_COMPARE(peer->bytesAvailable(), expectedBytes);
        QTRY_COMPARE(writer.bufferedWriteBytes, qint64(0));
        QDataStream input(peer->readAll());
        QByteArray received;
        int methods = 0;
        int headers = 0;
        while (!input.atEnd()) {
            quint8 type = 0;
            quint16 channel = 0;
            quint32 payloadSize = 0;
            input >> type >> channel >> payloadSize;
            QVERIFY(payloadSize + 8 <= quint32(writer.frameMax));
            QCOMPARE(channel, quint16(exchange->channelNumber()));
            QByteArray framePayload(int(payloadSize), char(0));
            QCOMPARE(input.readRawData(framePayload.data(), framePayload.size()), framePayload.size());
            quint8 end = 0;
            input >> end;
            QCOMPARE(end, quint8(QAmqpFrame::FRAME_END));
            if (type == QAmqpFrame::Body)
                received += framePayload;
            else if (type == QAmqpFrame::Method)
                ++methods;
            else if (type == QAmqpFrame::Header)
                ++headers;
        }
        QCOMPARE(methods, 2);
        QCOMPARE(headers, 2);
        QCOMPARE(received, firstPayload + secondPayload);
        peer->abort();
        QTRY_COMPARE(writer.socket->state(), QAbstractSocket::UnconnectedState);
    }
    QCOMPARE(failures.count(), 0);
    QCOMPARE(rejected.count(), 0);
}

void tst_QAMQPFlow::conservativePublishReservations()
{
    QCOMPARE(QAmqpExchangePrivate::publishReservation(100, 0, 4096), qint64(200));
    QCOMPARE(QAmqpExchangePrivate::publishReservation(100, 4088, 4096), qint64(2 * (100 + 4088 + 8)));
    QCOMPARE(QAmqpExchangePrivate::publishReservation(100, 4089, 4096), qint64(2 * (100 + 4089 + 16)));
    QAmqpClient client;
    QAmqpExchange *exchange = client.createExchange("reservation-boundary");
    QCOMPARE(exchange->publish(QByteArray(4089, 'p'), "route", "text/plain"), QAmqpExchange::Queued);
    const qlonglong required = client.bufferedWriteBytes();
    QCOMPARE(exchange->cancelPendingPublishes(), 1);
    client.setMaxWriteQueueBytes(required - 1);
    QCOMPARE(exchange->publish(QByteArray(4089, 'p'), "route", "text/plain"), QAmqpExchange::RejectedLimit);
    QCOMPARE(client.bufferedWriteBytes(), qlonglong(0));
    client.setMaxWriteQueueBytes(required);
    QCOMPARE(exchange->publish(QByteArray(4089, 'p'), "route", "text/plain"), QAmqpExchange::Queued);
    QCOMPARE(client.bufferedWriteBytes(), required);
}

void tst_QAMQPFlow::publishMetadataFrameLimits()
{
    int argc = 0;
    char *argv[] = {nullptr};
    QCoreApplication app(argc, argv);
    QAmqpMethodFrame method(QAmqpFrame::Basic, 40);
    method.setChannel(1);
    method.setArguments(QByteArray(4084, 'm'));
    QCOMPARE(encodeFrame(method).size(), 4096);
    QVERIFY(QAmqpExchangePrivate::headerFitsFrameLimit(encodeFrame(method), 4096));
    method.setArguments(QByteArray(4085, 'm'));
    QVERIFY(!QAmqpExchangePrivate::headerFitsFrameLimit(encodeFrame(method), 4096));

    QAmqpTable headers;
    headers.insert("large", QByteArray());
    QAmqpContentFrame content(QAmqpFrame::Basic);
    content.setChannel(1);
    content.setBodySize(0);
    content.setProperty(QAmqpMessage::Headers, headers);
    const int baseBytes = encodeFrame(content).size();
    headers.insert("large", QByteArray(4096 - baseBytes, 'h'));
    content.setProperty(QAmqpMessage::Headers, headers);
    QCOMPARE(encodeFrame(content).size(), 4096);
    QVERIFY(QAmqpExchangePrivate::headerFitsFrameLimit(encodeFrame(content), 4096));
    headers.insert("large", QByteArray(4097 - baseBytes, 'h'));
    content.setProperty(QAmqpMessage::Headers, headers);
    QVERIFY(!QAmqpExchangePrivate::headerFitsFrameLimit(encodeFrame(content), 4096));

    ControlTestClient client;
    QAmqpExchange *exchange = client.createExchange("metadata-limit");
    QSignalSpy rejected(exchange, &QAmqpExchange::publishRejected);
    QCOMPARE(exchange->publish(QByteArray("payload"), "route", "text/plain", headers),
             QAmqpExchange::RejectedLimit);
    QCOMPARE(rejected.count(), 1);
    QCOMPARE(rejected.first().at(0).value<QAmqpExchange::PublishError>(),
             QAmqpExchange::FrameSizeLimitExceeded);
    QCOMPARE(client.bufferedWriteBytes(), qlonglong(0));

    QTcpServer server;
    QTcpSocket *peer = connectControlWriter(client, server);
    QVERIFY(peer);
    QAmqpClientPrivate &writer = *client.state();
    writer.connected = true;
    writer.frameMax = 8192;
    QAmqpExchangePrivate *exchangeState = dynamic_cast<QAmqpExchangePrivate *>(
        writer.methodHandlersByChannel.value(exchange->channelNumber()).first());
    QVERIFY(exchangeState);
    exchangeState->opened = true;
    QCOMPARE(exchange->publish(QByteArray("payload"), "route", "text/plain", headers),
             QAmqpExchange::AcceptedForWrite);
    const qint64 expectedBytes = writer.socketPendingBytes;
    QTRY_COMPARE(peer->bytesAvailable(), expectedBytes);
    QVERIFY(QAmqpExchangePrivate::headerFitsFrameLimit(peer->readAll(), 8192));
    QTRY_COMPARE(client.bufferedWriteBytes(), qlonglong(0));
    QCOMPARE(rejected.count(), 1);
    exchangeState->flowActive = false;
    QCOMPARE(exchange->publish(QByteArray("payload"), "route", "text/plain", headers),
             QAmqpExchange::RejectedLimit);
    QCOMPARE(rejected.count(), 2);
    QCOMPARE(client.bufferedWriteBytes(), qlonglong(0));
}

void tst_QAMQPFlow::incomingFrameLimitIncludesOverhead()
{
    int argc = 0;
    char *argv[] = {nullptr};
    QCoreApplication app(argc, argv);
    QTcpServer server;
    ControlTestClient client;
    QAmqpClientPrivate &writer = *client.state();
    QTcpSocket *peer = connectControlWriter(client, server);
    QVERIFY(peer);
    writer.frameMax = 4096;
    QByteArray header;
    QDataStream headerStream(&header, QIODevice::WriteOnly);
    headerStream << quint8(QAmqpFrame::Body) << quint16(1) << quint32(4089);
    peer->write(header);
    peer->flush();
    QTRY_COMPARE(writer.socket->bytesAvailable(), qint64(header.size()));
    writer._q_readyRead();
    QTRY_VERIFY(peer->bytesAvailable() > 0);
    QDataStream response(peer->readAll());
    QAmqpMethodFrame close;
    response >> close;
    QCOMPARE(close.methodClass(), QAmqpFrame::Connection);
    QCOMPARE(close.id(), qint16(QAmqpClientPrivate::miClose));
    QDataStream arguments(close.arguments());
    quint16 code = 0;
    arguments >> code;
    QCOMPARE(code, quint16(QAMQP::FrameError));
    writer.socket->readAll();
    writer.frameMax = 0;
    QSignalSpy heartbeats(&client, &QAmqpClient::heartbeat);
    QAmqpHeartbeatFrame heartbeat;
    peer->write(encodeFrame(heartbeat));
    peer->flush();
    QTRY_COMPARE(writer.socket->bytesAvailable(), qint64(8));
    writer._q_readyRead();
    QCOMPARE(heartbeats.count(), 1);
}

void tst_QAMQPFlow::deferredFramingFailureIsObservable()
{
    int argc = 0;
    char *argv[] = {nullptr};
    QCoreApplication app(argc, argv);
    QTcpServer server;
    ControlTestClient client;
    QAmqpClientPrivate &writer = *client.state();
    QAmqpExchange *exchange = client.createExchange("failed-framing");
    QAmqpExchange *retained = client.createExchange("retained-framing");
    QCOMPARE(retained->publish("retained", "route"), QAmqpExchange::Queued);
    const qlonglong retainedBytes = client.bufferedWriteBytes();
    QCOMPARE(exchange->publish("queued", "route"), QAmqpExchange::Queued);
    QSignalSpy failures(exchange, &QAmqpExchange::publishFailed);
    QTcpSocket *peer = connectControlWriter(client, server);
    QVERIFY(peer);
    writer.connected = true;
    writer.frameMax = 2048;
    QAmqpExchangePrivate *exchangeState = dynamic_cast<QAmqpExchangePrivate *>(
        writer.methodHandlersByChannel.value(exchange->channelNumber()).first());
    QVERIFY(exchangeState);
    exchangeState->opened = true;
    exchangeState->flushPendingPublishes();
    QCOMPARE(failures.count(), 1);
    QCOMPARE(failures.first().at(0).value<QAmqpExchange::PublishError>(),
             QAmqpExchange::FrameSizeLimitExceeded);
    QVERIFY(exchangeState->pendingPublishes.isEmpty());
    QCOMPARE(client.bufferedWriteBytes(), retainedBytes);
    QCOMPARE(peer->bytesAvailable(), qint64(0));
}

void tst_QAMQPFlow::immediateWriterFailureDoesNotRetainReservation()
{
    int argc = 0;
    char *argv[] = {nullptr};
    QCoreApplication app(argc, argv);
    QTcpServer server;
    ControlTestClient client;
    QAmqpClientPrivate &writer = *client.state();
    QAmqpExchange *exchange = client.createExchange("failed-writer");
    QCOMPARE(exchange->publish("queued payload", "route"), QAmqpExchange::Queued);
    QTcpSocket *peer = connectControlWriter(client, server);
    QVERIFY(peer);
    static_cast<PartialWriteSocket *>(writer.socket)->maximumWriteSize = -1;
    writer.connected = true;
    client.setAutoReconnect(true, 50);
    QSignalSpy errors(&client, SIGNAL(error(QAMQP::Error)));
    QSignalSpy scheduled(&client, &QAmqpClient::reconnectScheduled);
    QSignalSpy discarded(&client, &QAmqpClient::writeQueueDiscarded);
    QAmqpExchangePrivate *exchangeState = dynamic_cast<QAmqpExchangePrivate *>(
        writer.methodHandlersByChannel.value(exchange->channelNumber()).first());
    QVERIFY(exchangeState);
    exchangeState->opened = true;
    exchangeState->flushPendingPublishes();
    QCOMPARE(errors.count(), 1);
    QCOMPARE(discarded.count(), 1);
    QVERIFY(discarded.first().at(0).toLongLong() > 0);
    QCOMPARE(client.writeQueueDiscardCount(), quint64(1));
    QCOMPARE(client.discardedWriteBytes(), discarded.first().at(0).toULongLong());
    QCOMPARE(writer.socket->state(), QAbstractSocket::UnconnectedState);
    QVERIFY(exchangeState->pendingPublishes.isEmpty());
    QCOMPARE(exchangeState->pendingPublishBytes, qint64(0));
    QCOMPARE(client.bufferedWriteBytes(), qlonglong(0));
    QCOMPARE(exchange->cancelPendingPublishes(), 0);
    QCOMPARE(client.scheduledReconnectDelay(), 1000);
    QTRY_COMPARE(scheduled.count(), 1);
    QCOMPARE(scheduled.first().at(1).toInt(), 1000);
    client.setAutoReconnect(false);
}

void tst_QAMQPFlow::silentPeerExpiresNegotiatedHeartbeat()
{
    int argc = 0;
    char *argv[] = {nullptr};
    QCoreApplication app(argc, argv);
    QTcpServer server;
    ControlTestClient client;
    QAmqpClientPrivate &writer = *client.state();
    QVERIFY(connectControlWriter(client, server));
    writer.connected = true;
    client.setAutoReconnect(true, 1000);
    QSignalSpy errors(&client, SIGNAL(error(QAMQP::Error)));
    QSignalSpy disconnected(&client, &QAmqpClient::disconnected);
    QAmqpMethodFrame tune(QAmqpFrame::Connection, QAmqpClientPrivate::miTune);
    QByteArray arguments;
    QDataStream stream(&arguments, QIODevice::WriteOnly);
    stream << quint16(16) << quint32(4096) << quint16(1);
    tune.setArguments(arguments);
    writer.tune(tune);
    QTRY_COMPARE(writer.socket->state(), QAbstractSocket::UnconnectedState);
    QCOMPARE(errors.count(), 1);
    QCOMPARE(disconnected.count(), 1);
    QVERIFY(client.errorString().contains("heartbeat", Qt::CaseInsensitive));
    QVERIFY(writer.reconnectTimer->isActive());
    writer.reconnectTimer->stop();
}

static QAmqpMethodFrame heartbeatTune(quint16 seconds)
{
    QAmqpMethodFrame tune(QAmqpFrame::Connection, QAmqpClientPrivate::miTune);
    QByteArray arguments;
    QDataStream stream(&arguments, QIODevice::WriteOnly);
    stream << quint16(16) << quint32(4096) << seconds;
    tune.setArguments(arguments);
    return tune;
}

class SixStreamPeer : public QObject
{
public:
    SixStreamPeer(ControlTestClient &client, const QList<QAmqpQueue *> &queues)
        : client(client), queues(queues), sessions(0), rejectedBinding(false) {}

    void accept(QTcpSocket *socket)
    {
        peer = socket;
        ++sessions;
        static_cast<PartialWriteSocket *>(client.state()->socket)->maximumWriteSize = 4093;
        client.state()->flushPendingWrites();
        QSharedPointer<QByteArray> input(new QByteArray);
        QSharedPointer<bool> headerRead(new bool(false));
        QObject::connect(socket, &QIODevice::readyRead, this,
                         [=] { receive(socket, *input, *headerRead); });
        QObject::connect(socket, &QAbstractSocket::disconnected, socket, &QObject::deleteLater);
        receive(socket, *input, *headerRead);
    }

    QByteArray delivery(int index, qulonglong tag, const QByteArray &payload, int declaredSize = -1)
    {
        QAmqpQueue *queue = queues[index];
        QAmqpMethodFrame delivered(QAmqpFrame::Basic, QAmqpQueuePrivate::bmDeliver);
        delivered.setChannel(queue->channelNumber());
        QByteArray arguments;
        QDataStream stream(&arguments, QIODevice::WriteOnly);
        QAmqpFrame::writeAmqpField(stream, QAmqpMetaType::ShortString, consumers.value(index));
        stream << tag << quint8(0);
        QAmqpFrame::writeAmqpField(stream, QAmqpMetaType::ShortString, "controlled");
        QAmqpFrame::writeAmqpField(stream, QAmqpMetaType::ShortString, "route");
        delivered.setArguments(arguments);
        QAmqpContentFrame content(QAmqpFrame::Basic);
        content.setChannel(queue->channelNumber());
        content.setBodySize(declaredSize < 0 ? payload.size() : declaredSize);
        QByteArray wire = encodeFrame(delivered) + encodeFrame(content);
        for (int offset = 0; offset < payload.size(); offset += 2048) {
            QAmqpContentBodyFrame body;
            body.setChannel(queue->channelNumber());
            body.setBody(payload.mid(offset, 2048));
            wire += encodeFrame(body);
        }
        return wire;
    }

    QTcpServer server;
    QPointer<QTcpSocket> peer;
    ControlTestClient &client;
    QList<QAmqpQueue *> queues;
    QHash<int, QString> consumers;
    int sessions;
    bool rejectedBinding;

private:
    void receive(QTcpSocket *socket, QByteArray &input, bool &headerRead)
    {
        input += socket->readAll();
        if (!headerRead) {
            if (input.size() < 8)
                return;
            QCOMPARE(input.left(8), QByteArray("AMQP\0\0\x09\x01", 8));
            input.remove(0, 8);
            headerRead = true;
            socket->write(encodeFrame(heartbeatTune(1)));
        }
        while (input.size() >= QAmqpFrame::HEADER_SIZE) {
            QDataStream header(input.left(QAmqpFrame::HEADER_SIZE));
            quint8 type = 0;
            quint16 channel = 0;
            quint32 size = 0;
            header >> type >> channel >> size;
            QVERIFY(size <= 4096);
            if (input.size() < qint64(size) + 8)
                return;
            const QByteArray wire = input.left(int(size) + 8);
            input.remove(0, wire.size());
            QCOMPARE(quint8(wire.at(wire.size() - 1)), quint8(QAmqpFrame::FRAME_END));
            if (type != QAmqpFrame::Method)
                continue;
            QAmqpMethodFrame request;
            QDataStream decoder(wire);
            decoder >> request;
            QCOMPARE(decoder.status(), QDataStream::Ok);
            int index = -1;
            for (int stream = 0; stream < queues.size(); ++stream) {
                if (queues[stream]->channelNumber() == channel)
                    index = stream;
            }
            QAmqpMethodFrame reply(request.methodClass(), request.id() + 1);
            reply.setChannel(channel);
            if (request.methodClass() == QAmqpFrame::Connection &&
                request.id() == QAmqpClientPrivate::miOpen) {
                reply.setArguments(QByteArray(1, char(0)));
            } else if (request.methodClass() == QAmqpFrame::Channel &&
                       request.id() == QAmqpChannelPrivate::miOpen) {
                reply.setArguments(QByteArray(4, char(0)));
            } else if (request.methodClass() == QAmqpFrame::Exchange &&
                       request.id() == QAmqpExchangePrivate::miDeclare) {
            } else if (index >= 0 && request.methodClass() == QAmqpFrame::Queue &&
                       request.id() == QAmqpQueuePrivate::miDeclare) {
                QByteArray arguments;
                QDataStream stream(&arguments, QIODevice::WriteOnly);
                QAmqpFrame::writeAmqpField(stream, QAmqpMetaType::ShortString, queues[index]->name());
                stream << quint32(0) << quint32(0);
                reply.setArguments(arguments);
            } else if (index >= 0 && request.methodClass() == QAmqpFrame::Queue &&
                       request.id() == QAmqpQueuePrivate::miBind) {
                if (sessions == 2 && index == 5 && !rejectedBinding) {
                    rejectedBinding = true;
                    reply = QAmqpMethodFrame(QAmqpFrame::Channel, QAmqpChannelPrivate::miClose);
                    reply.setChannel(channel);
                    QByteArray arguments;
                    QDataStream stream(&arguments, QIODevice::WriteOnly);
                    stream << quint16(404);
                    QAmqpFrame::writeAmqpField(stream, QAmqpMetaType::ShortString, "test binding unavailable");
                    stream << quint16(QAmqpFrame::Queue) << quint16(QAmqpQueuePrivate::miBind);
                    reply.setArguments(arguments);
                }
            } else if (index >= 0 && request.methodClass() == QAmqpFrame::Basic &&
                       request.id() == QAmqpQueuePrivate::bmConsume) {
                consumers[index] = QString("consumer-%1-%2").arg(sessions).arg(index);
                QByteArray arguments;
                QDataStream stream(&arguments, QIODevice::WriteOnly);
                QAmqpFrame::writeAmqpField(stream, QAmqpMetaType::ShortString, consumers[index]);
                reply.setArguments(arguments);
            } else {
                continue;
            }
            socket->write(encodeFrame(reply));
        }
    }
};

void tst_QAMQPFlow::sixStreamControlledRecovery_data()
{
    QTest::addColumn<bool>("heartbeatFailure");
    QTest::newRow("stopped-control-writer") << false;
    QTest::newRow("partial-writer-heartbeat-expiry") << true;
}

void tst_QAMQPFlow::sixStreamControlledRecovery()
{
    QFETCH(bool, heartbeatFailure);
    int argc = 0;
    char *argv[] = {nullptr};
    QCoreApplication app(argc, argv);
    const int streams = 6, cycles = 3;
    QVector<int> ready(streams, 0), received(streams, 0);
    QList<QAmqpQueue *> queues;
    ControlTestClient client;
    client.setMaxWriteQueueBytes(4 * 1024 * 1024);
    client.setAutoReconnect(true, 50);
    QAmqpExchange *exchange = client.createExchange("controlled");
    QVERIFY(exchange);
    for (int index = 0; index < streams; ++index) {
        QAmqpQueue *queue = client.createQueue(QString("controlled-%1").arg(index));
        QVERIFY(queue);
        queues.append(queue);
        queue->setMaxBufferedMessages(64);
        queue->setMaxBufferedBytes(4 * 1024 * 1024);
        queue->setMaxMessageSize(1024 * 1024);
    }
    SixStreamPeer fixture(client, queues);
    QVERIFY(fixture.server.listen(QHostAddress::LocalHost, 0));
    client.setHost("127.0.0.1");
    client.setPort(fixture.server.serverPort());
    QObject::connect(&client, &QAmqpClient::connected, &client,
                     [exchange] { exchange->declare(QAmqpExchange::Direct, QAmqpExchange::Durable); });
    for (int index = 0; index < streams; ++index) {
        QAmqpQueue *queue = queues[index];
        QObject::connect(exchange, &QAmqpExchange::declared, &client,
                         [queue] { queue->declare(QAmqpQueue::Durable); });
        QObject::connect(queue, &QAmqpQueue::declared, &client,
                         [queue, exchange] { queue->bind(exchange, "route"); });
        QObject::connect(queue, &QAmqpQueue::bound, &client,
                         [queue] { QVERIFY(queue->consume(QAmqpQueue::coNoAck)); });
        QObject::connect(queue, &QAmqpQueue::consuming, &client,
                         [&, index] { ready[index] = fixture.sessions; });
        QObject::connect(queue, &QAmqpQueue::messageReceived, &client,
                         [&, index] { ++received[index]; });
    }
    QSignalSpy connected(&client, &QAmqpClient::connected);
    QSignalSpy disconnected(&client, &QAmqpClient::disconnected);
    QSignalSpy errors(&client, SIGNAL(error(QAMQP::Error)));
    QSignalSpy bindingErrors(queues[5], SIGNAL(error(QAMQP::Error)));
    QSignalSpy discarded(&client, &QAmqpClient::writeQueueDiscarded);
    int ticks = 0;
    QTimer pulse;
    QObject::connect(&pulse, &QTimer::timeout, &client, [&] { ++ticks; });
    pulse.start(5);
    QObject::connect(&client, &QAmqpClient::disconnected, &client, [&] {
        for (QAmqpQueue *queue : queues) {
            QCOMPARE(queue->bufferedMessageCount(), 0);
            QCOMPARE(queue->bufferedMessageBytes(), qlonglong(0));
            QCOMPARE(queue->discardedMessageCount(), quint64(0));
            auto *state = dynamic_cast<QAmqpQueuePrivate *>(
                client.state()->methodHandlersByChannel.value(queue->channelNumber()).first());
            QVERIFY(state);
            QVERIFY(!state->currentMessage.isValid());
        }
        QVERIFY(client.state()->buffer.isEmpty());
    });
    QTcpSocket *peer = connectControlWriter(client, fixture.server, true);
    QVERIFY(peer);
    fixture.accept(peer);
    QObject::connect(&fixture.server, &QTcpServer::newConnection, &fixture,
                     [&] { fixture.accept(fixture.server.nextPendingConnection()); });
    const int children = client.children().size();
    QElapsedTimer elapsed;
    elapsed.start();
    quint64 abandonedTotal = 0;
    for (int cycle = 0; cycle <= cycles; ++cycle) {
        QTRY_COMPARE(connected.count(), cycle + 1);
        if (cycle == 1) {
            QTRY_COMPARE(bindingErrors.count(), 1);
            for (int index = 0; index < 5; ++index)
                QTRY_COMPARE(ready[index], fixture.sessions);
            QVERIFY(client.isConnected());
            QCOMPARE(ready[5], 1);
            QVERIFY(!queues[5]->isConsuming());
            QCOMPARE(received[5], 1);
            queues[5]->reopen();
            queues[5]->declare(QAmqpQueue::Durable);
        }
        for (int index = 0; index < streams; ++index) {
            QTRY_COMPARE(ready[index], fixture.sessions);
            QVERIFY(queues[index]->isConsuming());
        }
        for (int index = 0; index < streams; ++index)
            fixture.peer->write(fixture.delivery(index, 1, QByteArray(8192, char('a' + index))));
        for (int index = 0; index < streams; ++index) {
            QTRY_COMPARE(received[index], cycle + 1);
            QCOMPARE(queues[index]->bufferedMessageCount(), 1);
            QCOMPARE(queues[index]->bufferedMessageBytes(), qlonglong(8192));
            QCOMPARE(queues[index]->dequeue().payload(), QByteArray(8192, char('a' + index)));
            QCOMPARE(queues[index]->bufferedMessageCount(), 0);
            QCOMPARE(queues[index]->bufferedMessageBytes(), qlonglong(0));
            QCOMPARE(client.createQueue(queues[index]->name()), queues[index]);
            QCOMPARE(queues[index]->channelNumber(), index + 2);
        }
        QTRY_COMPARE(client.bufferedWriteBytes(), qlonglong(0));
        QTRY_COMPARE(client.state()->bufferedControlBytes, qint64(0));
        QCOMPARE(client.children().size(), children);
        QCOMPARE(client.state()->nextChannelNumber, quint16(7));
        QCOMPARE(client.findChildren<QAmqpQueue *>().size(), streams);
        QCOMPARE(client.findChildren<QAmqpExchange *>().size(), 1);
        if (cycle == cycles)
            break;
        const int partial = cycle % streams;
        fixture.peer->write(fixture.delivery(partial, 2, QByteArray(2048, 'x'), 8192));
        if (heartbeatFailure) {
            QAmqpContentBodyFrame body;
            body.setChannel(queues[partial]->channelNumber());
            body.setBody(QByteArray(2048, 'y'));
            fixture.peer->write(encodeFrame(body).left(100));
        }
        QTRY_COMPARE(queues[partial]->bufferedMessageBytes(), qlonglong(2048));
        QCOMPARE(queues[partial]->bufferedMessageCount(), 1);
        auto *socket = static_cast<PartialWriteSocket *>(client.state()->socket);
        socket->maximumWriteSize = heartbeatFailure ? 127 : 0;
        QCOMPARE(exchange->publish(QByteArray(128 * 1024, 'p'), "route"),
                 QAmqpExchange::AcceptedForWrite);
        socket->maximumWriteSize = 0;
        QTRY_VERIFY(client.state()->inFlightWrites.isEmpty());
        QVERIFY(client.bufferedWriteBytes() > 0);
        QVERIFY(client.bufferedWriteBytes() <= client.maxWriteQueueBytes());
        abandonedTotal += quint64(client.state()->socketPendingBytes);
        const int before = ticks;
        if (!heartbeatFailure) {
            QAmqpHeartbeatFrame heartbeat;
            QVERIFY(client.state()->sendFrame(heartbeat));
            client.state()->controlWriteTimer->start(20);
        }
        QTRY_COMPARE(disconnected.count(), cycle + 1);
        QVERIFY(ticks > before);
        QCOMPARE(errors.count(), cycle + 1);
        QCOMPARE(errors.last().at(0).value<QAMQP::Error>(),
                 heartbeatFailure ? QAMQP::ConnectionForcedError : QAMQP::ResourceError);
        QCOMPARE(discarded.count(), cycle + 1);
        QCOMPARE(client.writeQueueDiscardCount(), quint64(cycle + 1));
        QCOMPARE(client.discardedWriteBytes(), abandonedTotal);
    }
    QCOMPARE(bindingErrors.count(), 1);
    QCOMPARE(client.writeQueueOverflowCount(), quint64(0));
    QCOMPARE(client.reconnectAttemptCount(), quint64(cycles));
    qInfo() << "Controlled six-stream recovery PASS: cycles" << cycles << "streams" << streams
            << "deliveries" << (cycles + 1) * streams << "payload-bytes" << (cycles + 1) * streams * 8192
            << "elapsed-ms" << elapsed.elapsed()
            << "attempts" << client.reconnectAttemptCount() << "writer-discards" << discarded.count()
            << "discarded-write-bytes" << client.discardedWriteBytes()
            << "final-buffered-bytes" << client.bufferedWriteBytes() << "ticks" << ticks;
    client.setAutoReconnect(false);
    client.abort();
    QTRY_COMPARE(disconnected.count(), cycles + 1);
}

class HeartbeatTrafficProbe : public QAmqpMethodFrameHandler
{
public:
    HeartbeatTrafficProbe() : calls(0) {}
    bool _q_method(const QAmqpMethodFrame &) override { ++calls; return true; }
    int calls;
};

void tst_QAMQPFlow::inboundTrafficKeepsHeartbeatAlive_data()
{
    QTest::addColumn<bool>("heartbeatFrames");
    QTest::newRow("ordinary-method-traffic") << false;
    QTest::newRow("heartbeat-traffic") << true;
}

void tst_QAMQPFlow::inboundTrafficKeepsHeartbeatAlive()
{
    QFETCH(bool, heartbeatFrames);
    int argc = 0;
    char *argv[] = {nullptr};
    QCoreApplication app(argc, argv);
    QTcpServer server;
    ControlTestClient client;
    QAmqpClientPrivate &writer = *client.state();
    QTcpSocket *peer = connectControlWriter(client, server);
    QVERIFY(peer);
    writer.connected = true;
    HeartbeatTrafficProbe probe;
    writer.methodHandlersByChannel[1].append(&probe);
    QObject::connect(writer.socket, &QIODevice::readyRead, &client, [&writer] { writer._q_readyRead(); });
    QSignalSpy errors(&client, SIGNAL(error(QAMQP::Error)));
    QSignalSpy heartbeats(&client, &QAmqpClient::heartbeat);
    writer.tune(heartbeatTune(1));
    QCOMPARE(writer.heartbeatTimer->interval(), 500);
    QAmqpMethodFrame method(QAmqpFrame::Basic, QAmqpChannelPrivate::bmQosOk);
    method.setChannel(1);
    QAmqpHeartbeatFrame heartbeat;
    const QByteArray activity = heartbeatFrames ? encodeFrame(heartbeat) : encodeFrame(method);
    QTimer traffic;
    QObject::connect(&traffic, &QTimer::timeout, &client, [peer, activity] {
        peer->write(activity);
        peer->flush();
    });
    traffic.start(100);
    bool observedActivePeriod = false;
    QTimer::singleShot(1500, &client, [&observedActivePeriod] { observedActivePeriod = true; });
    QTRY_VERIFY(observedActivePeriod);
    QCOMPARE(errors.count(), 0);
    QCOMPARE(writer.socket->state(), QAbstractSocket::ConnectedState);
    QVERIFY(heartbeatFrames ? heartbeats.count() > 0 : probe.calls > 0);
    traffic.stop();
    QTRY_COMPARE(writer.socket->state(), QAbstractSocket::UnconnectedState);
    QCOMPARE(errors.count(), 1);
    QVERIFY(!writer.heartbeatTimer->isActive());
    QVERIFY(!writer.receiveHeartbeatTimer->isActive());
    QVERIFY(!writer.lastReceived.isValid());
    QVERIFY(!writer.reconnectTimer->isActive());
    for (int attempt = 0; attempt < 4; ++attempt)
        writer._q_checkHeartbeat();
    QCOMPARE(errors.count(), 1);
}

void tst_QAMQPFlow::zeroHeartbeatDisablesWatchdog()
{
    int argc = 0;
    char *argv[] = {nullptr};
    QCoreApplication app(argc, argv);
    QTcpServer server;
    ControlTestClient client;
    QAmqpClientPrivate &writer = *client.state();
    QVERIFY(connectControlWriter(client, server));
    writer.connected = true;
    QSignalSpy errors(&client, SIGNAL(error(QAMQP::Error)));
    writer.tune(heartbeatTune(1));
    QVERIFY(writer.receiveHeartbeatTimer->isActive());
    writer.heartbeatDelay = 0;
    writer.tune(heartbeatTune(0));
    QVERIFY(!writer.heartbeatTimer->isActive());
    QVERIFY(!writer.receiveHeartbeatTimer->isActive());
    QVERIFY(!writer.lastReceived.isValid());
    bool observedSilentPeriod = false;
    QTimer::singleShot(1200, &client, [&observedSilentPeriod] { observedSilentPeriod = true; });
    QTRY_VERIFY(observedSilentPeriod);
    writer._q_checkHeartbeat();
    QCOMPARE(errors.count(), 0);
    QCOMPARE(writer.socket->state(), QAbstractSocket::ConnectedState);
}

void tst_QAMQPFlow::disconnectStopsHeartbeatTimers()
{
    int argc = 0;
    char *argv[] = {nullptr};
    QCoreApplication app(argc, argv);
    QTcpServer server;
    ControlTestClient client;
    QAmqpClientPrivate &writer = *client.state();
    QTcpSocket *peer = connectControlWriter(client, server);
    QVERIFY(peer);
    writer.connected = true;
    writer.tune(heartbeatTune(1));
    peer->abort();
    QTRY_COMPARE(writer.socket->state(), QAbstractSocket::UnconnectedState);
    QVERIFY(!writer.heartbeatTimer->isActive());
    QVERIFY(!writer.receiveHeartbeatTimer->isActive());
    QVERIFY(!writer.lastReceived.isValid());
    peer = connectControlWriter(client, server);
    QVERIFY(peer);
    writer.connected = true;
    writer.tune(heartbeatTune(1));
    writer.closed = true;
    writer._q_checkHeartbeat();
    QVERIFY(!writer.heartbeatTimer->isActive());
    QVERIFY(!writer.receiveHeartbeatTimer->isActive());
    QVERIFY(!writer.lastReceived.isValid());
    writer.closed = false;
    writer.tune(heartbeatTune(1));
    writer._q_disconnect();
    QVERIFY(!writer.heartbeatTimer->isActive());
    QVERIFY(!writer.receiveHeartbeatTimer->isActive());
    QVERIFY(!writer.lastReceived.isValid());
    writer.socket->abort();
}

void tst_QAMQPFlow::heartbeatTimeoutReconnectsOnce()
{
    int argc = 0;
    char *argv[] = {nullptr};
    QCoreApplication app(argc, argv);
    QTcpServer server;
    QVERIFY(server.listen(QHostAddress::LocalHost, 0));
    ControlTestClient client;
    client.setHost("127.0.0.1");
    client.setPort(server.serverPort());
    client.setAutoReconnect(true, 50);
    QAmqpClientPrivate &writer = *client.state();
    QSignalSpy connected(&client, &QAmqpClient::connected);
    QSignalSpy disconnected(&client, &QAmqpClient::disconnected);
    QSignalSpy errors(&client, SIGNAL(error(QAMQP::Error)));
    QSignalSpy scheduled(&client, &QAmqpClient::reconnectScheduled);
    QSignalSpy started(&client, &QAmqpClient::reconnectAttemptStarted);
    int connections = 0;
    QPointer<QTcpSocket> responsivePeer;
    QTimer traffic;
    QObject::connect(&traffic, &QTimer::timeout, &client, [&responsivePeer] {
        if (responsivePeer) {
            QAmqpHeartbeatFrame heartbeat;
            responsivePeer->write(encodeFrame(heartbeat));
            responsivePeer->flush();
        }
    });
    QObject::connect(&server, &QTcpServer::newConnection, &client, [&] {
        QTcpSocket *peer = server.nextPendingConnection();
        ++connections;
        QAmqpMethodFrame openOk(QAmqpFrame::Connection, QAmqpClientPrivate::miOpenOk);
        openOk.setArguments(QByteArray(1, char(0)));
        peer->write(encodeFrame(heartbeatTune(1)) + encodeFrame(openOk));
        peer->flush();
        if (connections > 1) {
            responsivePeer = peer;
            traffic.start(100);
        }
    });
    client.connectToHost();
    QTRY_COMPARE(connected.count(), 2);
    QCOMPARE(connections, 2);
    QCOMPARE(disconnected.count(), 1);
    QCOMPARE(errors.count(), 1);
    QCOMPARE(scheduled.count(), 1);
    QCOMPARE(started.count(), 1);
    QCOMPARE(scheduled.first().at(0).toULongLong(), quint64(1));
    QCOMPARE(scheduled.first().at(1).toInt(), 50);
    QCOMPARE(started.first(), scheduled.first());
    QCOMPARE(client.reconnectAttemptCount(), quint64(1));
    QCOMPARE(client.reconnectAttempt(), quint64(0));
    QCOMPARE(client.scheduledReconnectDelay(), 0);
    QVERIFY(client.isConnected());
    QVERIFY(!writer.reconnectTimer->isActive());
    QVERIFY(writer.receiveHeartbeatTimer->isActive());
    bool observedRecoveredPeriod = false;
    QTimer::singleShot(1500, &client, [&observedRecoveredPeriod] { observedRecoveredPeriod = true; });
    QTRY_VERIFY(observedRecoveredPeriod);
    QCOMPARE(connections, 2);
    QCOMPARE(errors.count(), 1);
    QCOMPARE(connected.count(), 2);
    client.setAutoReconnect(false);
    traffic.stop();
    client.abort();
    QTRY_COMPARE(disconnected.count(), 2);
    QVERIFY(!writer.receiveHeartbeatTimer->isActive());
    QVERIFY(!writer.lastReceived.isValid());
    QVERIFY(!writer.reconnectTimer->isActive());
}

void tst_QAMQPFlow::sustainedPublishPressure_data()
{
    QTest::addColumn<int>("deferredState");
    QTest::newRow("channel-not-open") << 0;
    QTest::newRow("flow-paused") << 1;
    QTest::newRow("socket-disconnected") << 2;
}

void tst_QAMQPFlow::sustainedPublishPressure()
{
    QFETCH(int, deferredState);
    int argc = 0;
    char *argv[] = {nullptr};
    QCoreApplication app(argc, argv);
    QTcpServer server;
    ControlTestClient client;
    QAmqpClientPrivate &writer = *client.state();
    writer.maxWriteQueueBytes = 64 * 1024;
    writer.frameMax = 4096;
    QAmqpExchange *exchange = client.createExchange("pressure-publish");
    QAmqpExchangePrivate *exchangeState = dynamic_cast<QAmqpExchangePrivate *>(
        writer.methodHandlersByChannel.value(exchange->channelNumber()).first());
    QVERIFY(exchangeState);
    QTcpSocket *peer = connectControlWriter(client, server);
    QVERIFY(peer);
    QSignalSpy rejected(exchange, &QAmqpExchange::publishRejected);
    QSignalSpy overflow(&client, &QAmqpClient::writeQueueOverflow);
    QSignalSpy confirmed(exchange, &QAmqpExchange::allMessagesDelivered);
    QSignalSpy errors(&client, SIGNAL(error(QAMQP::Error)));
    QAmqpTable metadata;
    metadata.insert("metadata", QByteArray(2400, 'h'));
    for (int cycle = 0; cycle < 32; ++cycle) {
        if (deferredState == 2) {
            peer->abort();
            QTRY_COMPARE(writer.socket->state(), QAbstractSocket::UnconnectedState);
            QVERIFY(!client.isConnected());
        } else {
            writer.connected = true;
        }
        exchangeState->opened = deferredState == 1;
        exchangeState->flowActive = deferredState != 1;
        QList<QByteArray> admitted;
        qlonglong reservedBytes = 0;
        bool limitReached = false;
        for (int index = 0; index < 8; ++index) {
            QByteArray payload(12000, char('a' + index));
            payload.replace(0, 8, QByteArray::number(cycle * 100 + index).rightJustified(8, '0'));
            const QAmqpExchange::PublishResult result =
                exchange->publish(payload, "route", "application/octet-stream", metadata);
            if (result == QAmqpExchange::RejectedLimit) {
                limitReached = true;
                QCOMPARE(client.bufferedWriteBytes(), reservedBytes);
                break;
            }
            QCOMPARE(result, QAmqpExchange::Queued);
            admitted.append(payload);
            reservedBytes = client.bufferedWriteBytes();
            QVERIFY(reservedBytes <= client.maxWriteQueueBytes());
            QVERIFY(reservedBytes > qlonglong(admitted.size()) * payload.size());
        }
        QVERIFY(limitReached);
        QCOMPARE(admitted.size(), 2);
        QCOMPARE(exchangeState->pendingPublishes.size(), admitted.size());
        QCOMPARE(writer.socketPendingBytes, qint64(0));
        if (deferredState == 2) {
            peer = connectControlWriter(client, server);
            QVERIFY(peer);
        }
        writer.connected = true;
        PartialWriteSocket *socket = static_cast<PartialWriteSocket *>(writer.socket);
        socket->maximumWriteSize = 0;
        exchangeState->opened = true;
        exchangeState->flowActive = true;
        exchangeState->flushPendingPublishes();
        QVERIFY(exchangeState->pendingPublishes.isEmpty());
        QCOMPARE(exchangeState->pendingPublishBytes, qint64(0));
        QCOMPARE(writer.pendingWrites.size(), admitted.size());
        QVERIFY(client.bufferedWriteBytes() < reservedBytes);
        QVERIFY(client.bufferedWriteBytes() <= client.maxWriteQueueBytes());
        const QAmqpMethodFrame sameChannel =
            QAmqpChannelPrivate::flowOkFrame(quint16(exchange->channelNumber()), true);
        const QAmqpMethodFrame otherChannel = QAmqpChannelPrivate::flowOkFrame(2, true);
        QAmqpHeartbeatFrame heartbeat;
        QVERIFY(writer.sendFrame(sameChannel));
        QVERIFY(writer.sendFrame(otherChannel));
        QVERIFY(writer.sendFrame(heartbeat));
        const qint64 expectedBytes = writer.socketPendingBytes + writer.bufferedControlBytes;
        const qlonglong blockedBytes = client.bufferedWriteBytes();
        bool eventLoopServiced = false;
        QTimer::singleShot(1, &client, [&eventLoopServiced] { eventLoopServiced = true; });
        QTRY_VERIFY(eventLoopServiced);
        QCOMPARE(peer->bytesAvailable(), qint64(0));
        QCOMPARE(client.bufferedWriteBytes(), blockedBytes);
        socket->maximumWriteSize = 127;
        writer.flushPendingWrites();
        QTRY_COMPARE(peer->bytesAvailable(), expectedBytes);
        QTRY_COMPARE(client.bufferedWriteBytes(), qlonglong(0));
        QTRY_COMPARE(writer.bufferedControlBytes, qint64(0));
        QVERIFY(writer.pendingWrites.isEmpty());
        QVERIFY(writer.controlWrites.isEmpty());
        QVERIFY(writer.inFlightWrites.isEmpty());
        const QByteArray wire = peer->readAll();
        QDataStream input(wire);
        QList<QByteArray> delivered;
        QByteArray payload;
        qulonglong remaining = 0;
        int heartbeatCount = 0;
        int otherControls = 0;
        int sameControls = 0;
        int publishes = 0;
        while (!input.atEnd()) {
            const qint64 frameStart = input.device()->pos();
            quint8 type = 0;
            quint16 channel = 0;
            quint32 size = 0;
            input >> type >> channel >> size;
            QVERIFY(size + 8 <= 4096);
            QByteArray framePayload(int(size), char(0));
            QCOMPARE(input.readRawData(framePayload.data(), framePayload.size()), framePayload.size());
            quint8 end = 0;
            input >> end;
            QCOMPARE(end, quint8(QAmqpFrame::FRAME_END));
            if (type == QAmqpFrame::Heartbeat) {
                QCOMPARE(channel, quint16(0));
                QCOMPARE(size, quint32(0));
                ++heartbeatCount;
            } else if (type == QAmqpFrame::Method) {
                QDataStream methodStream(framePayload);
                quint16 methodClass = 0, methodId = 0;
                methodStream >> methodClass >> methodId;
                if (methodClass == QAmqpFrame::Basic) {
                    QCOMPARE(methodId, quint16(QAmqpExchangePrivate::bmPublish));
                    QCOMPARE(channel, quint16(exchange->channelNumber()));
                    QCOMPARE(remaining, qulonglong(0));
                    ++publishes;
                } else {
                    QCOMPARE(methodClass, quint16(QAmqpFrame::Channel));
                    QCOMPARE(methodId, quint16(QAmqpChannelPrivate::miFlowOk));
                    if (channel == exchange->channelNumber()) {
                        QCOMPARE(remaining, qulonglong(0));
                        QCOMPARE(delivered.size(), admitted.size());
                        ++sameControls;
                    } else {
                        QCOMPARE(channel, quint16(2));
                        ++otherControls;
                    }
                }
            } else if (type == QAmqpFrame::Header) {
                QCOMPARE(channel, quint16(exchange->channelNumber()));
                QCOMPARE(remaining, qulonglong(0));
                QDataStream headerStream(wire.mid(int(frameStart), int(size + 8)));
                QAmqpContentFrame content;
                headerStream >> content;
                QCOMPARE(headerStream.status(), QDataStream::Ok);
                QCOMPARE(content.property(QAmqpMessage::Headers).toHash().value("metadata").toByteArray(),
                         QByteArray(2400, 'h'));
                remaining = qulonglong(content.bodySize());
                payload.clear();
            } else {
                QCOMPARE(type, quint8(QAmqpFrame::Body));
                QCOMPARE(channel, quint16(exchange->channelNumber()));
                QVERIFY(size <= remaining);
                payload += framePayload;
                remaining -= size;
                if (!remaining)
                    delivered.append(payload);
            }
        }
        QCOMPARE(input.status(), QDataStream::Ok);
        QCOMPARE(remaining, qulonglong(0));
        QCOMPARE(publishes, admitted.size());
        QCOMPARE(delivered, admitted);
        QCOMPARE(heartbeatCount, 1);
        QCOMPARE(otherControls, 1);
        QCOMPARE(sameControls, 1);
        QCOMPARE(confirmed.count(), 0);
        QCOMPARE(rejected.count(), 0);
        QCOMPARE(errors.count(), 0);
    }
    QCOMPARE(overflow.count(), 32);
}

void tst_QAMQPFlow::controlFramesRespectPublishSequence()
{
    int argc = 0;
    char *argv[] = {nullptr};
    QCoreApplication app(argc, argv);
    QTcpServer server;
    ControlTestClient client;
    QAmqpClientPrivate &writer = *client.state();
    QTcpSocket *peer = connectControlWriter(client, server);
    QVERIFY(peer);

    QAmqpMethodFrame publish(QAmqpFrame::Basic, 40);
    publish.setChannel(1);
    QByteArray arguments;
    QDataStream publishArguments(&arguments, QIODevice::WriteOnly);
    publishArguments << quint16(0);
    QAmqpFrame::writeAmqpField(publishArguments, QAmqpMetaType::ShortString, "exchange");
    QAmqpFrame::writeAmqpField(publishArguments, QAmqpMetaType::ShortString, "route");
    publishArguments << quint8(0);
    publish.setArguments(arguments);
    QAmqpContentFrame content(QAmqpFrame::Basic);
    content.setChannel(1);
    content.setBodySize(71 * 1024);
    QAmqpContentBodyFrame largeBody;
    largeBody.setChannel(1);
    largeBody.setBody(QByteArray(70 * 1024, 'a'));
    QAmqpContentBodyFrame smallBody;
    smallBody.setChannel(1);
    smallBody.setBody(QByteArray(1024, 'b'));
    const QByteArray prefix = encodeFrame(publish) + encodeFrame(content) + encodeFrame(largeBody);
    const QByteArray suffix = encodeFrame(smallBody);
    QVERIFY(writer.sendFrameBatch(prefix + suffix));
    QVERIFY(!writer.pendingWrites.isEmpty());
    QVERIFY(writer.pendingWrites.head().offset < writer.pendingWrites.head().frameEnd);

    const QAmqpMethodFrame sameChannel = QAmqpChannelPrivate::flowOkFrame(1, true);
    const QAmqpMethodFrame otherChannel = QAmqpChannelPrivate::flowOkFrame(2, true);
    QAmqpHeartbeatFrame heartbeat;
    QVERIFY(writer.sendFrame(sameChannel));
    QVERIFY(writer.sendFrame(otherChannel));
    QVERIFY(writer.sendFrame(heartbeat));
    QVERIFY(writer.sendFrameBatch(prefix + suffix));
    const QByteArray expected = prefix + encodeFrame(otherChannel) + encodeFrame(heartbeat) +
        suffix + encodeFrame(sameChannel) + prefix + suffix;
    bool eventLoopServiced = false;
    QTimer::singleShot(0, &client, [&eventLoopServiced] { eventLoopServiced = true; });
    QTRY_COMPARE(peer->bytesAvailable(), qint64(expected.size()));
    QCOMPARE(peer->readAll(), expected);
    QVERIFY(eventLoopServiced);
    QTRY_COMPARE(writer.bufferedWriteBytes, qint64(0));
    QTRY_COMPARE(writer.bufferedControlBytes, qint64(0));
}

void tst_QAMQPFlow::partialControlFrameCannotBeInterrupted()
{
    int argc = 0;
    char *argv[] = {nullptr};
    QCoreApplication app(argc, argv);
    QTcpServer server;
    ControlTestClient client;
    QAmqpClientPrivate &writer = *client.state();
    QTcpSocket *peer = connectControlWriter(client, server);
    QVERIFY(peer);

    QAmqpContentBodyFrame firstBody;
    firstBody.setChannel(1);
    firstBody.setBody(QByteArray(60 * 1024, 'a'));
    QAmqpMethodFrame control(QAmqpFrame::Connection, QAmqpClientPrivate::miStartOk);
    control.setArguments(QByteArray(16 * 1024, 'c'));
    QAmqpContentBodyFrame secondBody;
    secondBody.setChannel(2);
    secondBody.setBody(QByteArray(1024, 'b'));
    QAmqpHeartbeatFrame heartbeat;
    QVERIFY(writer.sendFrameBatch(encodeFrame(firstBody)));
    QVERIFY(writer.sendFrame(control));
    QVERIFY(!writer.controlWrites.isEmpty());
    QVERIFY(writer.controlWrites.head().offset > 0);
    QVERIFY(writer.controlWrites.head().offset < writer.controlWrites.head().data.size());
    QVERIFY(writer.sendFrameBatch(encodeFrame(secondBody)));
    QVERIFY(writer.sendFrame(heartbeat));
    const QByteArray expected = encodeFrame(firstBody) + encodeFrame(control) +
        encodeFrame(heartbeat) + encodeFrame(secondBody);
    QTRY_COMPARE(peer->bytesAvailable(), qint64(expected.size()));
    QCOMPARE(peer->readAll(), expected);
    QTRY_COMPARE(writer.bufferedWriteBytes, qint64(0));
    QTRY_COMPARE(writer.bufferedControlBytes, qint64(0));
}

void tst_QAMQPFlow::controlReserveExhaustionIsObservable()
{
    int argc = 0;
    char *argv[] = {nullptr};
    QCoreApplication app(argc, argv);
    QTcpServer server;
    ControlTestClient client;
    QAmqpClientPrivate &writer = *client.state();
    QVERIFY(connectControlWriter(client, server));
    client.setAutoReconnect(true);
    QSignalSpy errors(&client, SIGNAL(error(QAMQP::Error)));
    QSignalSpy scheduled(&client, &QAmqpClient::reconnectScheduled);
    QAmqpMethodFrame control(QAmqpFrame::Connection, QAmqpClientPrivate::miStartOk);
    control.setArguments(QByteArray(QAmqpClientPrivate::ControlWriteQueueBytes - 12, 'c'));
    QVERIFY(writer.sendFrame(control));
    QCOMPARE(writer.bufferedControlBytes, qint64(QAmqpClientPrivate::ControlWriteQueueBytes));
    QAmqpHeartbeatFrame heartbeat;
    QVERIFY(!writer.sendFrame(heartbeat));
    QCOMPARE(errors.count(), 1);
    QCOMPARE(client.error(), QAMQP::ResourceError);
    QCOMPARE(writer.socket->state(), QAbstractSocket::UnconnectedState);
    QCOMPARE(writer.bufferedControlBytes, qint64(0));
    QVERIFY(writer.reconnectTimer->isActive());
    QCOMPARE(client.scheduledReconnectDelay(), 1000);
    QTRY_COMPARE(scheduled.count(), 1);
    QCOMPARE(scheduled.first().at(1).toInt(), 1000);
    client.setAutoReconnect(false);
}

void tst_QAMQPFlow::controlWriteTimeoutIsObservable()
{
    int argc = 0;
    char *argv[] = {nullptr};
    QCoreApplication app(argc, argv);
    QTcpServer server;
    ControlTestClient client;
    QAmqpClientPrivate &writer = *client.state();
    QVERIFY(connectControlWriter(client, server));
    static_cast<PartialWriteSocket *>(writer.socket)->maximumWriteSize = 0;
    client.setAutoReconnect(true);
    QSignalSpy errors(&client, SIGNAL(error(QAMQP::Error)));
    QSignalSpy scheduled(&client, &QAmqpClient::reconnectScheduled);
    QAmqpHeartbeatFrame heartbeat;
    QVERIFY(writer.sendFrame(heartbeat));
    writer.controlWriteTimer->start(1);
    QTRY_COMPARE(errors.count(), 1);
    QCOMPARE(client.error(), QAMQP::ResourceError);
    QCOMPARE(writer.socket->state(), QAbstractSocket::UnconnectedState);
    QCOMPARE(writer.bufferedControlBytes, qint64(0));
    QVERIFY(writer.reconnectTimer->isActive());
    QCOMPARE(client.scheduledReconnectDelay(), 1000);
    QTRY_COMPARE(scheduled.count(), 1);
    QCOMPARE(scheduled.first().at(1).toInt(), 1000);
    client.setAutoReconnect(false);
}

void tst_QAMQPFlow::saturatedBudgetAllowsStartupAndReconnect()
{
    int argc = 0;
    char *argv[] = {nullptr};
    QCoreApplication app(argc, argv);
    QTcpServer server;
    ControlTestClient client;
    QAmqpClientPrivate &writer = *client.state();
    writer.maxWriteQueueBytes = 1;
    QVERIFY(writer.reserveWriteBytes(1));
    for (int attempt = 0; attempt < 2; ++attempt) {
        QTcpSocket *peer = connectControlWriter(client, server);
        QVERIFY(peer);
        writer._q_socketConnected();
        writer.tuneOk();
        writer.open();
        QAmqpMethodFrame channelOpen(QAmqpFrame::Channel, QAmqpChannelPrivate::miOpen);
        channelOpen.setChannel(1);
        channelOpen.setArguments(QByteArray(1, char(0)));
        QVERIFY(writer.sendFrame(channelOpen));
        QAmqpHeartbeatFrame heartbeat;
        QVERIFY(writer.sendFrame(heartbeat));

        QAmqpMethodFrame tuneOk(QAmqpFrame::Connection, QAmqpClientPrivate::miTuneOk);
        QByteArray tuneArguments;
        QDataStream tuneStream(&tuneArguments, QIODevice::WriteOnly);
        tuneStream << quint16(writer.channelMax) << qint32(writer.frameMax)
                   << quint16(writer.heartbeatDelay);
        tuneOk.setArguments(tuneArguments);
        QAmqpMethodFrame connectionOpen(QAmqpFrame::Connection, QAmqpClientPrivate::miOpen);
        QByteArray openArguments;
        QDataStream openStream(&openArguments, QIODevice::WriteOnly);
        QAmqpFrame::writeAmqpField(openStream, QAmqpMetaType::ShortString, writer.virtualHost);
        openStream << quint8(0) << quint8(0);
        connectionOpen.setArguments(openArguments);
        const QByteArray expected = QByteArray("AMQP\0\0\x09\x01", 8) + encodeFrame(tuneOk) +
            encodeFrame(connectionOpen) + encodeFrame(channelOpen) + encodeFrame(heartbeat);
        QTRY_COMPARE(peer->bytesAvailable(), qint64(expected.size()));
        QCOMPARE(peer->readAll(), expected);
        QTRY_COMPARE(writer.bufferedControlBytes, qint64(0));
        QCOMPARE(writer.bufferedWriteBytes, qint64(1));
        peer->abort();
        QTRY_COMPARE(writer.socket->state(), QAbstractSocket::UnconnectedState);
        QCOMPARE(writer.bufferedWriteBytes, qint64(1));
    }
    writer.releaseWriteBytes(1);
}

void tst_QAMQPFlow::writeQueueDiscardOnDisconnect()
{
    int argc = 0;
    char *argv[] = {nullptr};
    QCoreApplication app(argc, argv);
    QTcpServer server;
    QVERIFY(server.listen(QHostAddress::LocalHost, 0));

    QAmqpClient client;
    QAmqpClientPrivate writer(&client);
    writer.socket = new QSslSocket(&client);
    writer.maxWriteQueueBytes = 10 * 1024 * 1024;
    QObject::connect(writer.socket, &QIODevice::bytesWritten, &client,
                     [&writer](qint64 bytes) { writer._q_bytesWritten(bytes); });
    QObject::connect(writer.socket, &QAbstractSocket::disconnected, &client,
                     [&writer] { writer._q_socketDisconnected(); });
    QSignalSpy connected(writer.socket, &QAbstractSocket::connected);
    QSignalSpy discarded(&client, &QAmqpClient::writeQueueDiscarded);
    QSignalSpy disconnected(&client, &QAmqpClient::disconnected);

    writer.socket->connectToHost(QHostAddress::LocalHost, server.serverPort());
    QVERIFY(connected.wait(1000));
    QTRY_VERIFY(server.hasPendingConnections());
    QTcpSocket *peer = server.nextPendingConnection();
    QVERIFY(peer);

    QVERIFY(writer.sendFrameBatch(QByteArray(8 * 1024 * 1024, 'x')));
    QVERIFY(writer.bufferedWriteBytes > 0);
    peer->abort();
    QVERIFY(disconnected.wait(1000));
    QCOMPARE(discarded.count(), 1);
    QVERIFY(discarded.at(0).at(0).toLongLong() > 0);
    QCOMPARE(writer.bufferedWriteBytes, qint64(0));
}

void tst_QAMQPFlow::flowStateResetOnReconnect()
{
    TestChannel channel;
    channel.receiveMethod(flowFrame(channel.channelNumber(), false));
    QVERIFY(!channel.isFlowActive());

    // a reconnected channel starts out active again, otherwise publishes would
    // stay queued forever waiting for a channel.flow that never arrives
    channel.resetState();
    QVERIFY(channel.isFlowActive());
}

void tst_QAMQPFlow::writerDiagnosticCounters_data()
{
    QTest::addColumn<int>("maximumWriteSize");
    QTest::newRow("stopped") << 0;
    QTest::newRow("partial") << 4093;
}

void tst_QAMQPFlow::writerDiagnosticCounters()
{
    QFETCH(int, maximumWriteSize);
    int argc = 0;
    char *argv[] = {nullptr};
    QCoreApplication app(argc, argv);
    QTcpServer server;
    ControlTestClient client;
    QAmqpClientPrivate &writer = *client.state();
    QAmqpExchange *deferred = client.createExchange("retained-diagnostics");
    QCOMPARE(deferred->publish("deferred", "route"), QAmqpExchange::Queued);
    const qlonglong retained = client.bufferedWriteBytes();
    QSignalSpy overflow(&client, &QAmqpClient::writeQueueOverflow);
    QSignalSpy discarded(&client, &QAmqpClient::writeQueueDiscarded);
    quint64 observedOverflows = 0, observedDiscards = 0, observedBytes = 0;
    QObject::connect(&client, &QAmqpClient::writeQueueOverflow, &client,
                     [&](qlonglong) {
        QCOMPARE(client.writeQueueOverflowCount(), ++observedOverflows);
    });
    QObject::connect(&client, &QAmqpClient::writeQueueDiscarded, &client,
                     [&](qlonglong bytes) {
        observedBytes += quint64(bytes);
        QCOMPARE(client.writeQueueDiscardCount(), ++observedDiscards);
        QCOMPARE(client.discardedWriteBytes(), observedBytes);
    });
    for (int cycle = 0; cycle < 2; ++cycle) {
        QVERIFY(connectControlWriter(client, server));
        static_cast<PartialWriteSocket *>(writer.socket)->maximumWriteSize = maximumWriteSize;
        writer.connected = true;
        const QByteArray payload(128 * 1024 + cycle, 'p');
        QVERIFY(writer.sendFrameBatch(payload));
        QCOMPARE(writer.socketPendingBytes, qint64(payload.size()));
        QCOMPARE(writer.inFlightWrites.isEmpty(), maximumWriteSize == 0);
        client.setMaxWriteQueueBytes(client.bufferedWriteBytes());
        QVERIFY(!writer.reserveWriteBytes(1));
        QVERIFY(!writer.reserveWriteBytes(1));
        QVERIFY(!writer.sendFrameBatch("overflow"));
        QCOMPARE(overflow.count(), (cycle + 1) * 3);
        client.setMaxWriteQueueBytes(16 * 1024 * 1024);
        writer.socket->abort();
        QCOMPARE(discarded.count(), cycle + 1);
        QCOMPARE(discarded.last().at(0).toLongLong(), qlonglong(payload.size()));
        QCOMPARE(client.bufferedWriteBytes(), retained);
        writer._q_socketDisconnected();
        QCOMPARE(discarded.count(), cycle + 1);
    }
    QCOMPARE(deferred->cancelPendingPublishes(), 1);
    QCOMPARE(client.bufferedWriteBytes(), qlonglong(0));
    QCOMPARE(client.writeQueueDiscardCount(), quint64(2));
    QCOMPARE(client.discardedWriteBytes(), observedBytes);
    ControlTestClient other;
    QCOMPARE(other.writeQueueOverflowCount(), quint64(0));
    QCOMPARE(other.writeQueueDiscardCount(), quint64(0));
    QCOMPARE(other.discardedWriteBytes(), quint64(0));
}

void tst_QAMQPFlow::writerDiagnosticSaturation()
{
    ControlTestClient client;
    QAmqpClientPrivate &writer = *client.state();
    const quint64 maximum = (std::numeric_limits<quint64>::max)();
    writer.writeQueueOverflows = maximum - 1;
    writer.writeQueueDiscards = maximum - 1;
    writer.discardedWriteBytes = maximum - 4;
    client.setMaxWriteQueueBytes(0);
    QSignalSpy overflow(&client, &QAmqpClient::writeQueueOverflow);
    QSignalSpy discarded(&client, &QAmqpClient::writeQueueDiscarded);
    for (int cycle = 0; cycle < 2; ++cycle) {
        QVERIFY(!writer.reserveWriteBytes(1));
        QCOMPARE(client.writeQueueOverflowCount(), maximum);
        writer.socketPendingBytes = 3;
        writer.bufferedWriteBytes = 3;
        writer._q_socketDisconnected();
        QCOMPARE(client.writeQueueDiscardCount(), maximum);
        QCOMPARE(client.discardedWriteBytes(), cycle == 0 ? maximum - 1 : maximum);
    }
    QCOMPARE(overflow.count(), 2);
    QCOMPARE(discarded.count(), 2);
}

QTEST_APPLESS_MAIN(tst_QAMQPFlow)
#include "tst_qamqpflow.moc"