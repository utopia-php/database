<?php

namespace Tests\Unit\Documents\Interleaving;

final readonly class Read
{
    /**
     * @param  list<string>  $ids  The document ids the find asked for
     * @param  list<string>  $found  The document ids of the rows it returned
     * @param  bool  $locked  Whether it locked the rows it returned until the open transaction ends
     * @param  bool  $transaction  Whether it ran in an open transaction
     */
    public function __construct(
        public string $collection,
        public array $ids,
        public array $found,
        public int|string|null $tenant,
        public bool $locked,
        public bool $transaction,
    ) {
    }
}
