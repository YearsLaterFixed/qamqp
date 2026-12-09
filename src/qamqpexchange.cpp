#include <QEventLoop>
/* Fork modifications Copyright (C) 2026 Fabian Suhr (YearsLaterFixed).
 * Modified: 2026-12-09. Upstream: https://github.com/mbroadst/qamqp
 * Fork/Contact: https://github.com/YearsLaterFixed/qamqp
 * See LICENSING.md at repository root for inherited rights and notices. */
#include <QDataStream>
#include <QTimer>
#include <QDebug>
#include <QBuffer>
#include <QtEndian>
#include <limits>

#include "qamqpexchange.h"
#include "qamqpexchange_p.h"
#include "qamqpqueue.h"
#include "qamqpglobal.h"
#include "qamqpclient.h"

namespace {
bool hasInvalidTableKey(const QVariant &value, int depth = 0)
{
    if (depth >= 32)
        return false;
    if (value.userType() == QMetaType::QVariantHash) {
        const QVariantHash hash = value.toHash();
        for (QVariantHash::const_iterator it = hash.constBegin(); it != hash.constEnd(); ++it) {
            if (!QAmqpFrame::isValidShortString(it.key()) || hasInvalidTableKey(it.value(), depth + 1))
                return true;
        }
    } else if (value.userType() == QMetaType::QVariantList) {
        const QVariantList list = value.toList();
        foreach (const QVariant &entry, list) {
            if (hasInvalidTableKey(entry, depth + 1))
                return true;
        }
    }
    return false;
}

bool hasInvalidContentShortString(const QAmqpContentFrame &frame)
{
    const QAmqpMessage::Property fields[] = {
        QAmqpMessage::ContentType, QAmqpMessage::ContentEncoding,
        QAmqpMessage::CorrelationId, QAmqpMessage::ReplyTo, QAmqpMessage::Expiration,
        QAmqpMessage::MessageId, QAmqpMessage::Type, QAmqpMessage::UserId,
        QAmqpMessage::AppId, QAmqpMessage::ClusterID
    };
    for (QAmqpMessage::Property field : fields) {
        if (!QAmqpFrame::isValidShortString(frame.property(field).toString()))
            return true;
    }
    return hasInvalidTableKey(frame.property(QAmqpMessage::Headers));
}
}

QString QAmqpExchangePrivate::typeToString(QAmqpExchange::ExchangeType type)
{
    switch (type) {
    case QAmqpExchange::Direct: return QLatin1String("direct");
    case QAmqpExchange::FanOut: return QLatin1String("fanout");
    case QAmqpExchange::Topic: return QLatin1String("topic");
    case QAmqpExchange::Headers: return QLatin1String("headers");
    }

    return QLatin1String("direct");
}

QAmqpExchangePrivate::QAmqpExchangePrivate(QAmqpExchange *q)
    : QAmqpChannelPrivate(q),
      delayedDeclare(false),
      declared(false),
      nextDeliveryTag(0),
      pendingPublishBytes(0)
{
}

QAmqpExchangePrivate::~QAmqpExchangePrivate()
{
    clearPendingPublishes();
}

qint64 QAmqpExchangePrivate::clearPendingPublishes()
{
    qint64 reservedBytes = 0;
    foreach (const PendingPublish &publish, pendingPublishes) {
        if (publish.hasWriteReservation)
            reservedBytes += publish.reservedBytes;
    }
    pendingPublishes.clear();
    pendingPublishBytes = 0;
    releaseWriteBytes(reservedBytes);
    return reservedBytes;
}

void QAmqpExchangePrivate::resetInternalState()
{
    QAmqpChannelPrivate::resetInternalState();
    delayedDeclare = false;
    declared = false;
    nextDeliveryTag = 0;
}

bool QAmqpExchangePrivate::shouldDeferPublish(bool channelOpened, bool flowActive)
{
    return !channelOpened || !flowActive;
}

void QAmqpExchangePrivate::flowStateChanged(bool active)
{
    if (active)
        flushPendingPublishes();
}

void QAmqpExchangePrivate::flushPendingPublishes()
{
    if (shouldDeferPublish(opened, flowActive))
        return;

    while (!pendingPublishes.isEmpty()) {
        const PendingPublish &publish = pendingPublishes.head();
        QAmqpExchange::PublishError failure = QAmqpExchange::EncodingFailed;
        const QAmqpExchange::PublishResult result = sendPublish(publish, &failure);
        if (result != QAmqpExchange::AcceptedForWrite && result != QAmqpExchange::RejectedInvalid)
            return;
        const qint64 reservedBytes = publish.reservedBytes;
        pendingPublishBytes -= reservedBytes;
        pendingPublishes.dequeue();
        if (result == QAmqpExchange::RejectedInvalid) {
            releaseWriteBytes(reservedBytes);
            Q_Q(QAmqpExchange);
            QPointer<QAmqpExchange> guard(q);
            Q_EMIT q->publishFailed(failure);
            if (!guard)
                return;
        }
    }
}

void QAmqpExchangePrivate::declare()
{
    if (!opened) {
        delayedDeclare = true;
        return;
    }

    if (name.isEmpty()) {
        qAmqpDebug() << Q_FUNC_INFO << "attempting to declare an unnamed exchange, aborting...";
        return;
    }

    QAmqpMethodFrame frame(QAmqpFrame::Exchange, QAmqpExchangePrivate::miDeclare);
    frame.setChannel(channelNumber);

    QByteArray args;
    QDataStream stream(&args, QIODevice::WriteOnly);

    stream << qint16(0);    //reserved 1
    QAmqpFrame::writeAmqpField(stream, QAmqpMetaType::ShortString, name);
    QAmqpFrame::writeAmqpField(stream, QAmqpMetaType::ShortString, type);

    stream << qint8(options);
    QAmqpFrame::writeAmqpField(stream, QAmqpMetaType::Hash, arguments);

    qAmqpDebug("<- exchange#declare( name=%s, type=%s, passive=%d, durable=%d, no-wait=%d )",
               qPrintable(name), qPrintable(type),
               options.testFlag(QAmqpExchange::Passive), options.testFlag(QAmqpExchange::Durable),
               options.testFlag(QAmqpExchange::NoWait));

    frame.setArguments(args, stream.status());
    sendFrame(frame);
    delayedDeclare = false;
}

bool QAmqpExchangePrivate::_q_method(const QAmqpMethodFrame &frame)
{
    Q_Q(QAmqpExchange);
    if (QAmqpChannelPrivate::_q_method(frame))
        return true;

    if (frame.methodClass() == QAmqpFrame::Basic) {
        switch (frame.id()) {
        case bmAck:
        case bmNack:
            handleAckOrNack(frame);
            break;
        case bmReturn: basicReturn(frame); break;

        default:
            break;
        }

        return true;
    }

    if (frame.methodClass() == QAmqpFrame::Confirm) {
        if (frame.id() == cmConfirmOk) {
            Q_EMIT q->confirmsEnabled();
            return true;
        }
    }

    if (frame.methodClass() == QAmqpFrame::Exchange) {
        switch (frame.id()) {
        case miDeclareOk: declareOk(frame); break;
        case miDeleteOk: deleteOk(frame); break;

        default:
            break;
        }

        return true;
    }

    return false;
}

void QAmqpExchangePrivate::declareOk(const QAmqpMethodFrame &frame)
{
    Q_UNUSED(frame)
    Q_Q(QAmqpExchange);
    qAmqpDebug("-> exchange[ %s ]#declareOk()", qPrintable(name));
    declared = true;
    Q_EMIT q->declared();
}

void QAmqpExchangePrivate::deleteOk(const QAmqpMethodFrame &frame)
{
    Q_UNUSED(frame)
    Q_Q(QAmqpExchange);
    qAmqpDebug("-> exchange#deleteOk[ %s ]()", qPrintable(name));
    declared = false;
    Q_EMIT q->removed();
}

void QAmqpExchangePrivate::_q_disconnected()
{
    QAmqpChannelPrivate::_q_disconnected();
    qAmqpDebug() << "exchange disconnected: " << name;
    delayedDeclare = false;
    declared = false;
    unconfirmedDeliveryTags.clear();
}

void QAmqpExchangePrivate::basicReturn(const QAmqpMethodFrame &frame)
{
    Q_Q(QAmqpExchange);
    QByteArray data = frame.arguments();
    QDataStream stream(&data, QIODevice::ReadOnly);

    quint16 replyCode;
    stream >> replyCode;
    QString replyText = QAmqpFrame::readAmqpField(stream, QAmqpMetaType::ShortString).toString();
    QString exchangeName = QAmqpFrame::readAmqpField(stream, QAmqpMetaType::ShortString).toString();
    QString routingKey = QAmqpFrame::readAmqpField(stream, QAmqpMetaType::ShortString).toString();

    QAMQP::Error checkError = QAMQP::errorFromCode(replyCode);
    if (checkError != QAMQP::NoError) {
        error = checkError;
        errorString = qPrintable(replyText);
        Q_EMIT q->error(error);
    }

    qAmqpDebug("-> basic#return( reply-code=%d, reply-text=%s, exchange=%s, routing-key=%s )",
               replyCode, qPrintable(replyText), qPrintable(exchangeName), qPrintable(routingKey));
}

void QAmqpExchangePrivate::handleAckOrNack(const QAmqpMethodFrame &frame)
{
    Q_Q(QAmqpExchange);
    QByteArray data = frame.arguments();
    QDataStream stream(&data, QIODevice::ReadOnly);

    qlonglong deliveryTag =
        QAmqpFrame::readAmqpField(stream, QAmqpMetaType::LongLongUint).toLongLong();
    bool multiple = QAmqpFrame::readAmqpField(stream, QAmqpMetaType::Boolean).toBool();
    if (frame.id() == QAmqpExchangePrivate::bmAck) {
        if (deliveryTag == 0) {
            unconfirmedDeliveryTags.clear();
        } else {
            int idx = unconfirmedDeliveryTags.indexOf(deliveryTag);
            if (idx == -1) {
                return;
            }

            if (multiple) {
                unconfirmedDeliveryTags.remove(0, idx + 1);
            } else {
                unconfirmedDeliveryTags.remove(idx);
            }
        }

        if (unconfirmedDeliveryTags.isEmpty())
            Q_EMIT q->allMessagesDelivered();

    } else {
        qAmqpDebug() << "nacked(" << deliveryTag << "), multiple=" << multiple;
    }
}

//////////////////////////////////////////////////////////////////////////

QAmqpExchange::QAmqpExchange(int channelNumber, QAmqpClient *parent)
    : QAmqpChannel(new QAmqpExchangePrivate(this), parent)
{
    qRegisterMetaType<QAmqpExchange::PublishError>("QAmqpExchange::PublishError");
    Q_D(QAmqpExchange);
    d->init(channelNumber, parent);
}

QAmqpExchange::~QAmqpExchange()
{
}

void QAmqpExchange::channelOpened()
{
    Q_D(QAmqpExchange);
    if (d->delayedDeclare)
        d->declare();

    d->flushPendingPublishes();
}

void QAmqpExchange::channelClosed()
{
}

QAmqpExchange::ExchangeOptions QAmqpExchange::options() const
{
    Q_D(const QAmqpExchange);
    return d->options;
}

QString QAmqpExchange::type() const
{
    Q_D(const QAmqpExchange);
    return d->type;
}

bool QAmqpExchange::isDeclared() const
{
    Q_D(const QAmqpExchange);
    return d->declared;
}

void QAmqpExchange::declare(ExchangeType type, ExchangeOptions options, const QAmqpTable &args)
{
    declare(QAmqpExchangePrivate::typeToString(type), options, args);
}

void QAmqpExchange::declare(const QString &type, ExchangeOptions options, const QAmqpTable &args)
{
    Q_D(QAmqpExchange);
    d->type = type;
    d->options = options;
    d->arguments = args;
    d->declare();
}

void QAmqpExchange::remove(int options)
{
    Q_D(QAmqpExchange);
    QAmqpMethodFrame frame(QAmqpFrame::Exchange, QAmqpExchangePrivate::miDelete);
    frame.setChannel(d->channelNumber);

    QByteArray arguments;
    QDataStream stream(&arguments, QIODevice::WriteOnly);

    stream << qint16(0);    //reserved 1
    QAmqpFrame::writeAmqpField(stream, QAmqpMetaType::ShortString, d->name);
    stream << qint8(options);

    qAmqpDebug("<- exchange#delete( exchange=%s, if-unused=%d, no-wait=%d )",
               qPrintable(d->name), options & QAmqpExchange::roIfUnused, options & QAmqpExchange::roNoWait);

    frame.setArguments(arguments, stream.status());
    d->sendFrame(frame);
}

int QAmqpExchange::cancelPendingPublishes()
{
    Q_D(QAmqpExchange);
    const int count = d->pendingPublishes.size();
    const qlonglong reservedBytes = d->clearPendingPublishes();
    if (count)
        Q_EMIT pendingPublishesCancelled(count, reservedBytes);
    return count;
}

QAmqpExchange::PublishResult QAmqpExchange::publish(
    const QString &message, const QString &routingKey,
    const QAmqpMessage::PropertyHash &properties, int publishOptions)
{
    return publish(message.toUtf8(), routingKey, QLatin1String("text.plain"),
                   QAmqpTable(), properties, publishOptions);
}

QAmqpExchange::PublishResult QAmqpExchange::publish(
    const QByteArray &message, const QString &routingKey,
    const QString &mimeType, const QAmqpMessage::PropertyHash &properties,
    int publishOptions)
{
    return publish(message, routingKey, mimeType, QAmqpTable(), properties, publishOptions);
}

QAmqpExchange::PublishResult QAmqpExchange::publish(
    const QByteArray &message, const QString &routingKey, const QString &mimeType,
    const QAmqpTable &headers, const QAmqpMessage::PropertyHash &properties,
    int publishOptions)
{
    Q_D(QAmqpExchange);
    if (!QAmqpFrame::isValidShortString(d->name) ||
        !QAmqpFrame::isValidShortString(routingKey)) {
        Q_EMIT publishRejected(InvalidShortString);
        return RejectedInvalid;
    }

    QAmqpContentFrame validationFrame(QAmqpFrame::Basic);
    validationFrame.setProperty(QAmqpMessage::ContentType, mimeType);
    validationFrame.setProperty(QAmqpMessage::ContentEncoding, "utf-8");
    validationFrame.setProperty(QAmqpMessage::Headers, headers);
    QAmqpMessage::PropertyHash::ConstIterator validationIt;
    QAmqpMessage::PropertyHash::ConstIterator validationEnd = properties.constEnd();
    for (validationIt = properties.constBegin(); validationIt != validationEnd; ++validationIt)
        validationFrame.setProperty(validationIt.key(), validationIt.value());
    validationFrame.setBodySize(message.size());
    if (validationFrame.size() < 0) {
        Q_EMIT publishRejected(hasInvalidContentShortString(validationFrame)
                               ? InvalidShortString : EncodingFailed);
        return RejectedInvalid;
    }
    if (message.size() > d->client->maxWriteQueueBytes())
        return RejectedLimit;

    QAmqpExchangePrivate::PendingPublish publish;
    publish.message = message;
    publish.routingKey = routingKey;
    publish.mimeType = mimeType;
    publish.headers = headers;
    publish.properties = properties;
    publish.publishOptions = publishOptions;
    publish.encoded = d->serializePublishHeader(publish);
    publish.hasWriteReservation = false;
    publish.routingKey.clear();
    publish.mimeType.clear();
    publish.headers.clear();
    publish.properties.clear();
    if (publish.encoded.isEmpty()) {
        Q_EMIT publishRejected(EncodingFailed);
        return RejectedInvalid;
    }

    const bool deferred = QAmqpExchangePrivate::shouldDeferPublish(d->opened, d->flowActive);
    const qint32 frameLimit = deferred ? AMQP_FRAME_MIN_SIZE : d->client->frameMax();
    if (!QAmqpExchangePrivate::headerFitsFrameLimit(publish.encoded, frameLimit)) {
        Q_EMIT publishRejected(FrameSizeLimitExceeded);
        return RejectedLimit;
    }
    publish.reservedBytes = QAmqpExchangePrivate::publishReservation(
        publish.encoded.size(), publish.message.size(), frameLimit);
    if (publish.reservedBytes > std::numeric_limits<int>::max())
        return RejectedLimit;
    if ((deferred && (d->pendingPublishes.size() >= 1000 ||
                     publish.reservedBytes > 16 * 1024 * 1024 - d->pendingPublishBytes)) ||
        !d->reserveWriteBytes(publish.reservedBytes))
        return RejectedLimit;

    publish.hasWriteReservation = true;
    if (deferred) {
        d->pendingPublishes.enqueue(publish);
        d->pendingPublishBytes += publish.reservedBytes;
        return Queued;
    }

    PublishError failure = EncodingFailed;
    const PublishResult result = d->sendPublish(publish, &failure);
    if (result != AcceptedForWrite) {
        d->releaseWriteBytes(publish.reservedBytes);
        if (result == RejectedInvalid)
            Q_EMIT publishRejected(failure);
    }
    return result;
}

bool QAmqpExchangePrivate::headerFitsFrameLimit(const QByteArray &header, qint32 frameLimit)
{
    const qint64 maximum = frameLimit ? qMin(frameLimit, AMQP_FRAME_MAX) : AMQP_FRAME_MAX;
    qint64 offset = 0;
    while (offset < header.size()) {
        if (header.size() - offset < QAmqpFrame::HEADER_SIZE)
            return false;
        const uchar *bytes = reinterpret_cast<const uchar *>(header.constData() + offset);
        const qint64 size = QAmqpFrame::HEADER_SIZE + qFromBigEndian<quint32>(bytes + 3) +
            QAmqpFrame::FRAME_END_SIZE;
        if (size > maximum || size > header.size() - offset)
            return false;
        offset += size;
    }
    return maximum >= AMQP_FRAME_MIN_SIZE;
}

qint64 QAmqpExchangePrivate::publishReservation(qint64 headerBytes, qint64 bodyBytes,
                                              qint32 frameLimit)
{
    const qint64 maximum = frameLimit ? qMin(frameLimit, AMQP_FRAME_MAX) : AMQP_FRAME_MAX;
    const qint64 bodyCapacity = maximum - QAmqpFrame::HEADER_SIZE - QAmqpFrame::FRAME_END_SIZE;
    const qint64 frames = bodyBytes ? (bodyBytes + bodyCapacity - 1) / bodyCapacity : 0;
    return 2 * (headerBytes + bodyBytes + frames *
                (QAmqpFrame::HEADER_SIZE + QAmqpFrame::FRAME_END_SIZE));
}

QByteArray QAmqpExchangePrivate::serializePublishHeader(const PendingPublish &publish) const
{
    QByteArray data;
    QBuffer buffer(&data);
    if (!buffer.open(QIODevice::WriteOnly))
        return QByteArray();
    QDataStream stream(&buffer);

    QAmqpMethodFrame frame(QAmqpFrame::Basic, QAmqpExchangePrivate::bmPublish);
    frame.setChannel(channelNumber);

    QByteArray arguments;
    QDataStream out(&arguments, QIODevice::WriteOnly);

    out << qint16(0);   //reserved 1
    QAmqpFrame::writeAmqpField(out, QAmqpMetaType::ShortString, name);
    QAmqpFrame::writeAmqpField(out, QAmqpMetaType::ShortString, publish.routingKey);
    out << qint8(publish.publishOptions);

    qAmqpDebug("<- basic#publish( exchange=%s, routing-key=%s, mandatory=%d, immediate=%d )",
               qPrintable(name), qPrintable(publish.routingKey),
               publish.publishOptions & QAmqpExchange::poMandatory,
               publish.publishOptions & QAmqpExchange::poImmediate);

    frame.setArguments(arguments, out.status());
    stream << frame;

    QAmqpContentFrame content(QAmqpFrame::Basic);
    content.setChannel(channelNumber);
    content.setProperty(QAmqpMessage::ContentType, publish.mimeType);
    content.setProperty(QAmqpMessage::ContentEncoding, "utf-8");
    content.setProperty(QAmqpMessage::Headers, publish.headers);

    QAmqpMessage::PropertyHash::ConstIterator it;
    QAmqpMessage::PropertyHash::ConstIterator itEnd = publish.properties.constEnd();
    for (it = publish.properties.constBegin(); it != itEnd; ++it)
        content.setProperty(it.key(), it.value());
    content.setBodySize(publish.message.size());
    stream << content;

    return stream.status() == QDataStream::Ok ? data : QByteArray();
}

QByteArray QAmqpExchangePrivate::serializePublish(const PendingPublish &publish, qint32 frameLimit) const
{
    QByteArray data;
    data.reserve(int(publish.reservedBytes / 2));
    QDataStream stream(&data, QIODevice::WriteOnly);
    stream.writeRawData(publish.encoded.constData(), publish.encoded.size());
    const int fullSize = publish.message.size();
    const int frameOverhead = int(QAmqpFrame::HEADER_SIZE + QAmqpFrame::FRAME_END_SIZE);
    const int maximum = frameLimit ? qMin(frameLimit, AMQP_FRAME_MAX) : AMQP_FRAME_MAX;
    const int chunkSize = maximum - frameOverhead;
    for (int sent = 0; sent < fullSize; sent += chunkSize) {
        QAmqpContentBodyFrame body;
        QByteArray partition = QByteArray::fromRawData(publish.message.constData() + sent,
                                  qMin(chunkSize, fullSize - sent));
        body.setChannel(channelNumber);
        body.setBody(partition);
        stream << body;
    }

    return stream.status() == QDataStream::Ok ? data : QByteArray();
}

QAmqpExchange::PublishResult QAmqpExchangePrivate::sendPublish(
    const PendingPublish &publish, QAmqpExchange::PublishError *failure)
{
    if (!client || !client->isConnected() ||
        client->socketState() != QAbstractSocket::ConnectedState)
        return QAmqpExchange::NotConnected;
    if (!headerFitsFrameLimit(publish.encoded, client->frameMax())) {
        if (failure)
            *failure = QAmqpExchange::FrameSizeLimitExceeded;
        return QAmqpExchange::RejectedInvalid;
    }
    const QByteArray encoded = serializePublish(publish, client->frameMax());
    if (encoded.isEmpty() || encoded.size() > publish.reservedBytes / 2) {
        if (failure)
            *failure = QAmqpExchange::EncodingFailed;
        return QAmqpExchange::RejectedInvalid;
    }
    if (!sendFrameBatch(encoded, publish.hasWriteReservation ? publish.reservedBytes : 0))
        return QAmqpExchange::RejectedLimit;

    if (nextDeliveryTag > 0) {
        unconfirmedDeliveryTags.append(nextDeliveryTag);
        nextDeliveryTag++;
    }
    return QAmqpExchange::AcceptedForWrite;
}

void QAmqpExchange::enableConfirms(bool noWait)
{
    Q_D(QAmqpExchange);
    QAmqpMethodFrame frame(QAmqpFrame::Confirm, QAmqpExchangePrivate::cmConfirm);
    frame.setChannel(d->channelNumber);

    QByteArray arguments;
    QDataStream stream(&arguments, QIODevice::WriteOnly);
    stream << qint8(noWait ? 1 : 0);

    frame.setArguments(arguments);
    d->sendFrame(frame);

    // for tracking acks and nacks
    if (d->nextDeliveryTag == 0) d->nextDeliveryTag = 1;
}

bool QAmqpExchange::waitForConfirms(int msecs)
{
    Q_D(QAmqpExchange);

    QEventLoop loop;
    connect(this, SIGNAL(allMessagesDelivered()), &loop, SLOT(quit()));
    QTimer::singleShot(msecs, &loop, SLOT(quit()));
    loop.exec();

    return (d->unconfirmedDeliveryTags.isEmpty());
}
