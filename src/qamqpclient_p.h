#ifndef QAMQPCLIENT_P_H
/* Fork modifications Copyright (C) 2026 Fabian Suhr (YearsLaterFixed).
 * Modified: 2026-12-08. Upstream: https://github.com/mbroadst/qamqp
 * Fork/Contact: https://github.com/YearsLaterFixed/qamqp
 * See LICENSING.md at repository root for inherited rights and notices. */
#define QAMQPCLIENT_P_H

#include <QHash>
#include <QSharedPointer>
#include <QPointer>
#include <QQueue>
#include <QSet>
#include <QElapsedTimer>
#include <QAbstractSocket>
#include <QSslError>

#include "qamqpchannelhash_p.h"
#include "qamqpglobal.h"
#include "qamqpauthenticator.h"
#include "qamqptable.h"
#include "qamqpframe_p.h"

#define METHOD_ID_ENUM(name, id) name = id, name ## Ok

class QTimer;
class QSslSocket;
class QAmqpClient;
class QAmqpQueue;
class QAmqpExchange;
class QAmqpConnection;
class QAmqpAuthenticator;
class QAMQP_EXPORT QAmqpClientPrivate : public QAmqpMethodFrameHandler
{
public:
    enum MethodId {
        METHOD_ID_ENUM(miStart, 10),
        METHOD_ID_ENUM(miSecure, 20),
        METHOD_ID_ENUM(miTune, 30),
        METHOD_ID_ENUM(miOpen, 40),
        METHOD_ID_ENUM(miClose, 50)
    };

    QAmqpClientPrivate(QAmqpClient *q);
    virtual ~QAmqpClientPrivate();

    virtual void init();
    virtual void initSocket();
    void resetChannelState();
    void setUsername(const QString &username);
    void setPassword(const QString &password);
    bool parseConnectionString(const QString &uri);
    bool sendFrame(const QAmqpFrame &frame);
    bool sendFrameBatch(const QByteArray &data, qint64 reservedBytes = 0);
    bool enqueueWrite(const QByteArray &data, qint64 reservedBytes, bool control, bool heartbeat);
    bool canSendControl(int index) const;
    void failControlWrite(const QString &reason);
    bool reserveWriteBytes(qint64 bytes);
    void releaseWriteBytes(qint64 bytes);
    void flushPendingWrites();
    void flushDeferredPublishes();
    void _q_bytesWritten(qint64 bytes);
    static bool canReserveWriteBytes(qint64 bufferedBytes, qint64 requestedBytes,
                                     qint64 maximumBytes);
    quint16 allocateChannelNumber(int requestedChannelNumber);
    static quint16 negotiateChannelMax(quint16 clientChannelMax, quint16 serverChannelMax);
    static qint32 negotiateFrameMax(qint32 clientFrameMax, qint32 serverFrameMax);
    static quint16 negotiateHeartbeat(quint16 clientHeartbeat, quint16 serverHeartbeat);
    static QAmqpTable mergeClientProperties(const QAmqpTable &defaults,
                                             const QAmqpTable &custom);
    static bool validateDecodedFrame(const QAmqpFrame &frame,
                                     QDataStream::Status streamStatus,
                                     qint64 wirePayloadSize);
    static bool validateMethodArguments(const QAmqpMethodFrame &frame);

    void closeConnection();
    void cancelReconnect();
    void scheduleReconnect(int delay);
    void notifyReconnectScheduled(quint64 generation);
    void reconnect();

    // private slots
    void _q_socketConnected();
    void _q_socketDisconnected();
    void _q_readyRead();
    void _q_socketError(QAbstractSocket::SocketError error);
    void _q_heartbeat();
    void _q_checkHeartbeat();
    void stopHeartbeatTimers();
    virtual void _q_connect();
    void _q_disconnect();

    virtual bool _q_method(const QAmqpMethodFrame &frame);

    // method handlers, FROM server
    void start(const QAmqpMethodFrame &frame);
    void secure(const QAmqpMethodFrame &frame);
    void tune(const QAmqpMethodFrame &frame);
    void openOk(const QAmqpMethodFrame &frame);
    void closeOk(const QAmqpMethodFrame &frame);

    // method handlers, TO server
    void startOk();
    void secureOk();
    void tuneOk();
    void open();

    // method handlers, BOTH ways
    void close(int code, const QString &text, int classId = 0, int methodId = 0);
    void close(const QAmqpMethodFrame &frame);

    quint16 port;
    QString host;
    QString virtualHost;

    QSharedPointer<QAmqpAuthenticator> authenticator;

    // Network
    QByteArray buffer;
    bool autoReconnect;
    bool reconnectFixedTimeout;
    int timeout;
    bool connecting;
    bool useSsl;
    bool reconnectAllowed;
    bool reconnectPending;
    bool reconnectNotified;
    int reconnectDelay;
    quint64 reconnectGeneration;
    quint64 reconnectAttempt;
    quint64 reconnectAttempts;
    quint64 writeQueueOverflows;
    quint64 writeQueueDiscards;
    quint64 discardedWriteBytes;

    QSslSocket *socket;
    enum { ControlWriteQueueBytes = 64 * 1024 };
    struct PendingWrite {
        QByteArray data;
        qint64 offset;
        qint64 frameEnd;
        quint16 channel;
        quint64 sequence;
        bool heartbeat;
    };
    struct WriteSegment {
        qint64 bytes;
        bool control;
    };
    QQueue<PendingWrite> pendingWrites;
    QQueue<PendingWrite> controlWrites;
    QQueue<WriteSegment> inFlightWrites;
    qint64 bufferedWriteBytes;
    qint64 socketPendingBytes;
    qint64 maxWriteQueueBytes;
    qint64 bufferedControlBytes;
    quint64 nextWriteSequence;
    QSet<quint16> pendingChannelCloses;
    QHash<quint16, QList<QAmqpMethodFrameHandler*> > methodHandlersByChannel;
    QHash<quint16, QList<QAmqpContentFrameHandler*> > contentHandlerByChannel;
    QHash<quint16, QList<QAmqpContentBodyFrameHandler*> > bodyHandlersByChannel;

    // Connection
    bool closed;
    bool connected;
    QPointer<QTimer> heartbeatTimer;
    QPointer<QTimer> receiveHeartbeatTimer;
    QElapsedTimer lastReceived;
    QPointer<QTimer> controlWriteTimer;
    QPointer<QTimer> reconnectTimer;
    QAmqpTable customProperties;
    quint16 channelMax;
    quint16 nextChannelNumber;
    quint16 heartbeatDelay;
    qint32 frameMax;

    QAMQP::Error error;
    QString errorString;

    /*! Exchange objects */
    QAmqpChannelHash exchanges;

    /*! Named queue objects */
    QAmqpChannelHash queues;

    QAmqpClient * const q_ptr;
    Q_DECLARE_PUBLIC(QAmqpClient)

};

#endif // QAMQPCLIENT_P_H
