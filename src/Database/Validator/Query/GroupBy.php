<?php

namespace Utopia\Database\Validator\Query;

use Utopia\Database\Attribute;
use Utopia\Database\Document;
use Utopia\Database\Query;
use Utopia\Database\Validator\Query\Joined\Attributes;
use Utopia\Database\Validator\Query\Joined\Collection;

class GroupBy extends Base
{
    use Attributes;

    /**
     * @var array<string, true>
     */
    protected array $schema = [];

    /**
     * Every attribute of the collection, and whether it holds a column.
     *
     * @var array<string, bool>
     */
    protected array $columns = [];

    /**
     * The attributes whose values are stored encrypted.
     *
     * @var array<string, true>
     */
    protected array $encrypted = [];

    /**
     * @param  array<Attribute|Document>  $attributes
     * @param  bool  $sharedTables  Whether the tables hold `$tenant`, as they do under shared tables
     */
    public function __construct(array $attributes = [], protected bool $supportForAttributes = true, bool $sharedTables = false)
    {
        $attributes = \array_map(
            static fn (Attribute|Document $attribute): Attribute => $attribute instanceof Attribute ? $attribute : Attribute::fromDocument($attribute),
            $attributes,
        );

        foreach ($attributes as $attribute) {
            $this->schema[$attribute->key] = true;
            if (\in_array('encrypt', $attribute->filters, true)) {
                $this->encrypted[$attribute->key] = true;
            }
        }

        $this->schema += self::internalColumns($sharedTables);
        $this->columns = Collection::columns($attributes);
    }

    #[\Override]
    public function getMethodType(): string
    {
        return self::METHOD_TYPE_GROUP_BY;
    }

    #[\Override]
    protected function isValidQuery(Query $query): bool
    {
        $columns = $query->getValues();

        if (empty($columns)) {
            $this->message = 'GroupBy requires at least one attribute';

            return false;
        }

        foreach ($columns as $column) {
            if (! \is_string($column) || $column === '') {
                $this->message = 'GroupBy attributes must be non-empty strings';

                return false;
            }

            if (
                $this->supportForAttributes
                && ! isset($this->schema[$column])
                && ! $this->isJoinedAttribute($column)
            ) {
                return false;
            }

            if ($this->isEncrypted($column)) {
                $this->message = 'Cannot group by encrypted attribute: '.$column;

                return false;
            }

            if (($this->columns[$column] ?? true) === false) {
                $this->message = 'Cannot group by virtual relationship attribute: '.$column;

                return false;
            }
        }

        return true;
    }

    /**
     * Whether the attribute, this collection's or the join's it names, is stored encrypted: with a random IV, so
     * equal values are stored apart and a group of one would be a group of its document.
     */
    private function isEncrypted(string $attribute): bool
    {
        if (isset($this->schema[$attribute])) {
            return isset($this->encrypted[$attribute]);
        }

        $dot = \strpos($attribute, '.');
        $column = $dot === false ? $attribute : \substr($attribute, $dot + 1);

        return isset($this->joinOf($attribute)?->encrypted[$column]);
    }

    #[\Override]
    protected function acceptsMainAttribute(string $attribute): bool
    {
        return isset($this->schema[$attribute]);
    }
}
