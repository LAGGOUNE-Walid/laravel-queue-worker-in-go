<?php

namespace App\Jobs;

use App\Models\User;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Queue\Queueable;

class ProcessPodcast implements ShouldQueue
{
    use Queueable;

    public $timeout = 5;

    /**
     * Create a new job instance.
     */
    public function __construct(public User $user)
    {
        //
    }

    /**
     * Execute the job.
     */
    public function handle(): void
    {
        echo json_encode([
            'uuid' => $payload['uuid'] ?? null,
            'status' => 'done',
            'success' => true,
        ])."\n";
        flush();               // Flush PHP's output buffer
        fflush(STDOUT);        // Force flush system buffer
    }
}
