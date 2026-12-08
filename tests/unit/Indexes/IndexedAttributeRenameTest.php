<?php

namespace Tests\Unit\Indexes;

use PHPUnit\Framework\TestCase;
use Utopia\Database\Index;
use Utopia\Query\OrderDirection;

final class IndexedAttributeRenameTest extends TestCase
{
    public function testWithAttributesReplacesOnlyTheAttributes(): void
    {
        $index = Index::unique(key: 'by_city', attributes: ['city', 'name'], lengths: [32, null], orders: [OrderDirection::Desc, null]);

        $renamed = $index->withAttributes(['town', 'name']);

        $this->assertSame(['town', 'name'], $renamed->attributes);
        $this->assertSame('by_city', $renamed->key);
        $this->assertSame($index->type, $renamed->type);
        $this->assertSame([32, null], $renamed->lengths);
        $this->assertSame([OrderDirection::Desc, null], $renamed->orders);
        $this->assertSame(['city', 'name'], $index->attributes, 'The index it was made from must be left as it was');
    }
}
