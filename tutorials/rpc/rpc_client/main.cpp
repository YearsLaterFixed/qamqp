#include <QCoreApplication>
#include "fibonaccirpcclient.h"

int main(int argc, char **argv)
{
    QCoreApplication app(argc, argv);
    FibonacciRpcClient client;
    if (!client.connectToServer())
        return EXIT_FAILURE;

    if (!client.call(30))
        return EXIT_FAILURE;
    return app.exec();
}
