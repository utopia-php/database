<?php

namespace Tests\Unit;

use Utopia\Database\Document;

final class MappedDocument extends Document
{
    public readonly string $builtAs;

    public function __construct(array $input = [])
    {
        parent::__construct($input);
        $this->builtAs = $this->getId();
    }
}
