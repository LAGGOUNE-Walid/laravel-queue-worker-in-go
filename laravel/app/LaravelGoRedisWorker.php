<?php
namespace App;

use Illuminate\Queue\Worker;

class LaravelGoRedisWorker extends Worker {
    public function exposeSupportsAsyncSignals()
    {
        return $this->supportsAsyncSignals();
    }

    public function exposeListenForSignals()
    {
        return $this->listenForSignals();
    }

    public function exposeRegisterTimeoutHandler($job, $options)
    {
        return $this->registerTimeoutHandler($job, $options);
    }

    public function exposeResetTimeoutHandler()
    {
        return $this->resetTimeoutHandler();
    }
}