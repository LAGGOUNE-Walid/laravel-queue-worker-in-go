<?php

namespace App\Console\Commands;

use Illuminate\Console\Command;
use Illuminate\Container\Container;
use Illuminate\Queue\Jobs\RedisJob;
use Illuminate\Queue\RedisQueue;
use Illuminate\Queue\WorkerOptions;
use Throwable;

class RunJob extends Command
{
    // Signature with {payload} argument
    protected $signature = 'queue:run-job';

    protected $description = 'Run jobs continuously from STDIN (fed by Go pool)';

    public function handle(Container $container, RedisQueue $redisQueue)
    {

        while (ob_get_level()) {
            ob_end_clean();
        }
        ini_set('output_buffering', 'off');

        $worker = app('queue.go-worker');

        $worker = app('queue.go-worker');

        $stdin = fopen('php://stdin', 'r');
        while (($line = fgets($stdin)) !== false) {

            $data = json_decode(trim($line), true);
            if (! $data) {
                continue;
            }
            $payload = json_encode($data);
            // // $options = $data['woptions'] ?? [];
            $workerOptions = new WorkerOptions;

            $job = new RedisJob(
                $container,
                $redisQueue,
                $payload,
                '',
                '',
                ''
            );

            try {
                $supportsAsyncSignals = $worker->exposeSupportsAsyncSignals();
                if ($supportsAsyncSignals) {
                    $worker->exposeListenForSignals();
                    $worker->exposeRegisterTimeoutHandler($job, $workerOptions);
                }

                $worker->process($job->getConnectionName(), $job, $workerOptions);

                if ($supportsAsyncSignals) {
                    $worker->exposeResetTimeoutHandler();
                }

            } catch (Throwable $e) {
                var_dump($e);
                // $worker->exceptions->report($e);
            }
        }

    }
}
