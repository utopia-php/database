<?php

namespace Utopia\Database\Hook;

use Closure;
use Utopia\Database\Preimage;

/**
 * An optional check before a batch update or delete rereads its rows for update.
 * The check runs inside the transaction, including on retries. It may detach this
 * hook after discarding its recording. It must ignore any queued deliveries after
 * refusal. Throwing does not opt out or abort the mutation.
 */
final readonly class BudgetedPreimages implements Preimages
{
    /** @param Closure(string, int): void $check Collection id and number of possible rereads. */
    public function __construct(private Preimages $subscriber, private Closure $check)
    {
    }

    public function beforeBatch(string $collection, int $size): void
    {
        ($this->check)($collection, $size);
    }

    #[\Override]
    public function capture(Preimage $preimage): void
    {
        $this->subscriber->capture($preimage);
    }
}
