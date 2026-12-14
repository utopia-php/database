<?php

namespace Tests\Unit\Hook;

use Utopia\Database\Event\Domain;
use Utopia\Database\Hook\Lifecycle;
use Utopia\Database\Hook\Preimages;
use Utopia\Database\Preimage;

final class PreimagesLifecycleRecorder implements Lifecycle, Preimages
{
    /** @var list<string> */
    public array $captured = [];

    #[\Override]
    public function handle(Domain $event): void
    {
    }

    #[\Override]
    public function capture(Preimage $preimage): void
    {
        $this->captured[] = $preimage->collection.'/'.$preimage->id;
    }
}
