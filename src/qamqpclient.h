/*
 * SPDX-License-Identifier: LGPL-2.1-or-later
 * Copyright (C) 2012-2014 Alexey Shcherbakov
 * Copyright (C) 2014-2015 Matt Broadstone
 * Copyright (C) 2026 Fabian Suhr (YearsLaterFixed)
 * Modified: 2026-12-09 - authenticator ownership and null-input contract.
 * Upstream: https://github.com/mbroadst/qamqp
 * Fork/Contact: https://github.com/YearsLaterFixed/qamqp
 *
 * This file is part of the QAMQP Library.
 *
 * This library is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License as published by the Free Software Foundation; either
 * version 2.1 of the License, or (at your option) any later version.
 *
 * This library is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
 * Lesser General Public License for more details.
 */
#ifndef QAMQPCLIENT_H
#define QAMQPCLIENT_H

#include <QObject>
#include <QUrl>
#include <QHostAddress>
#include <QSslConfiguration>
#include <QSslError>

#include "qamqpglobal.h"

class QAmqpExchange;
class QAmqpQueue;
class QAmqpAuthenticator;
class QAmqpClientPrivate;
class QAMQP_EXPORT QAmqpClient : public QObject
{
    Q_OBJECT
    Q_PROPERTY(quint32 port READ port WRITE setPort)
    Q_PROPERTY(QString host READ host WRITE setHost)
    Q_PROPERTY(QString virtualHost READ virtualHost WRITE setVirtualHost)
    Q_PROPERTY(QString user READ username WRITE setUsername)
    Q_PROPERTY(QString password READ password WRITE setPassword)
    Q_PROPERTY(bool autoReconnect READ autoReconnect WRITE setAutoReconnect)
    Q_PROPERTY(qint32 channelMax READ channelMax WRITE setChannelMax)
    Q_PROPERTY(qint32 frameMax READ frameMax WRITE setFrameMax)
    Q_PROPERTY(qint32 heartbeatDelay READ heartbeatDelay WRITE setHeartbeatDelay)
    Q_PROPERTY(qlonglong maxWriteQueueBytes READ maxWriteQueueBytes WRITE setMaxWriteQueueBytes)

public:
    explicit QAmqpClient(QObject *parent = 0);
    ~QAmqpClient();

    // properties
    quint16 port() const;
    void setPort(quint16 port);

    QString host() const;
    void setHost(const QString &host);

    QString virtualHost() const;
    void setVirtualHost(const QString &virtualHost);

    QString username() const;
    // no default credential is set; must be called explicitly before connecting (or use setAuth())
    void setUsername(const QString &username);

    QString password() const;
    void setPassword(const QString &password);

    /*!
     * Transfers exclusive ownership of a heap-allocated authenticator to this
     * client. Do not pass stack, borrowed or independently shared objects.
     * The previous authenticator is released on replacement. Passing the
     * installed pointer again is a no-op; null warns and leaves it unchanged.
     */
    void setAuth(QAmqpAuthenticator *auth);
    /*! Returns a borrowed pointer; do not delete it or retain it after replacement
     * or client destruction.
     */
    QAmqpAuthenticator *auth() const;

    bool autoReconnect() const;
    void setAutoReconnect(bool value, int timeout = 0);

    // Automatic attempts only; the episode index resets at AMQP open-ok.
    bool isReconnectScheduled() const;
    int scheduledReconnectDelay() const;
    quint64 reconnectAttempt() const;
    quint64 reconnectAttemptCount() const;

    bool isConnected() const;

    qint32 channelMax() const;
    void setChannelMax(qint32 channelMax);

    qint32 frameMax() const;
    void setFrameMax(qint32 frameMax);

    qint32 heartbeatDelay() const;
    void setHeartbeatDelay(qint32 delay);

    qlonglong maxWriteQueueBytes() const;
    void setMaxWriteQueueBytes(qlonglong bytes);
    qlonglong bufferedWriteBytes() const;
    // Lifetime pressure/discard events and writer-owned discarded bytes.
    quint64 writeQueueOverflowCount() const;
    quint64 writeQueueDiscardCount() const;
    quint64 discardedWriteBytes() const;

    int writeTimeout() const;
    void setWriteTimeout(int msecs);

    void addCustomProperty(const QString &name, const QString &value);
    QString customProperty(const QString &name) const;

    QAbstractSocket::SocketError socketError() const;
    QAbstractSocket::SocketState socketState() const;

    QAMQP::Error error() const;
    QString errorString() const;

    QSslConfiguration sslConfiguration() const;
    void setSslConfiguration(const QSslConfiguration &config);

    static QString gitVersion();

    // channels
    QAmqpExchange *createExchange(int channelNumber = -1);
    QAmqpExchange *createExchange(const QString &name, int channelNumber = -1);

    QAmqpQueue *createQueue(int channelNumber = -1);
    QAmqpQueue *createQueue(const QString &name, int channelNumber = -1);

    // methods
    void connectToHost(const QString &uri = QString());
    void connectToHost(const QHostAddress &address, quint16 port = AMQP_PORT);
    void disconnectFromHost();
    void abort();

Q_SIGNALS:
    void connected();
    void disconnected();
    void heartbeat();
    void error(QAMQP::Error error);
    void socketErrorOccurred(QAbstractSocket::SocketError error);
    void socketStateChanged(QAbstractSocket::SocketState state);
    void writeQueueOverflow(qlonglong attemptedBytes);
    void writeQueueDiscarded(qlonglong discardedBytes);
    void sslErrors(const QList<QSslError> &errors);
    void reconnectScheduled(quint64 attempt, int delayMs);
    void reconnectAttemptStarted(quint64 attempt, int delayMs);
    
public Q_SLOTS:
    // ignores only the supplied certificate errors; use with care
    void ignoreSslErrors(const QList<QSslError> &errors);

protected:
    QAmqpClient(QAmqpClientPrivate *dd, QObject *parent = 0);

    Q_DISABLE_COPY(QAmqpClient)
    Q_DECLARE_PRIVATE(QAmqpClient)
    QScopedPointer<QAmqpClientPrivate> d_ptr;

private:
    Q_PRIVATE_SLOT(d_func(), void _q_socketConnected())
    Q_PRIVATE_SLOT(d_func(), void _q_socketDisconnected())
    Q_PRIVATE_SLOT(d_func(), void _q_readyRead())
    Q_PRIVATE_SLOT(d_func(), void _q_socketError(QAbstractSocket::SocketError error))
    Q_PRIVATE_SLOT(d_func(), void _q_heartbeat())
    Q_PRIVATE_SLOT(d_func(), void _q_connect())
    Q_PRIVATE_SLOT(d_func(), void _q_disconnect())

    friend class QAmqpChannelPrivate;
    friend class QAmqpQueuePrivate;
    friend class QAmqpExchangePrivate;

};

#endif // QAMQPCLIENT_H
