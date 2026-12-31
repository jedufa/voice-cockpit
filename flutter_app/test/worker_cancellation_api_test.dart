import 'dart:io';

import 'package:flutter_test/flutter_test.dart';
import 'package:voice_cockpit/api_client.dart';

void main() {
  test(
    'worker cancellation posts to existing endpoint and propagates errors',
    () async {
      final server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
      final api = CockpitApiClient(baseUrl: 'http://127.0.0.1:${server.port}');
      var status = HttpStatus.ok;
      final requests = <String>[];
      server.listen((request) async {
        requests.add('${request.method} ${request.uri.path}');
        await request.drain<void>();
        request.response.statusCode = status;
        request.response.write(
          status == HttpStatus.ok
              ? '{"ok":true}'
              : '{"detail":"worker not running"}',
        );
        await request.response.close();
      });
      try {
        await api.cancelWorker('task-one');
        expect(requests, ['POST /workers/task-one/cancel']);
        status = HttpStatus.notFound;
        await expectLater(
          api.cancelWorker('finished'),
          throwsA(isA<HttpException>()),
        );
        expect(requests.last, 'POST /workers/finished/cancel');
      } finally {
        api.dispose();
        await server.close(force: true);
      }
    },
  );
}
