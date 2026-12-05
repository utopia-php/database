<?php

namespace Tests\Unit\Hook;

use Utopia\Database\Hook\Preimages;
use Utopia\Database\Preimage;

final class PreimagesRecorder implements Preimages
{
    /** @var list<Preimage> */
    public array $captured = [];

    public function __construct(private readonly bool $throws = false)
    {
    }

    #[\Override]
    public function capture(Preimage $preimage): void
    {
        $this->captured[] = $preimage;

        if ($this->throws) {
            throw new \RuntimeException('The recorder failed');
        }
    }

    /**
     * @return list<string> One `collection/id` per pre-image, ending in `:absent` when no row was stored
     */
    public function names(): array
    {
        return \array_map(
            static fn (Preimage $preimage): string => $preimage->collection.'/'.$preimage->id.($preimage->existed() ? '' : ':absent'),
            $this->captured,
        );
    }
}
