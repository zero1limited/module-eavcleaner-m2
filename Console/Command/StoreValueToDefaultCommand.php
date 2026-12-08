<?php

namespace Hackathon\EAVCleaner\Console\Command;

use Magento\Framework\App\ProductMetadata;
use Magento\Framework\App\ProductMetadataInterface;
use Magento\Framework\App\ResourceConnection;
use Magento\Framework\Model\ResourceModel\IteratorFactory;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\InputInterface;
use Symfony\Component\Console\Input\InputOption;
use Symfony\Component\Console\Output\OutputInterface;
use Symfony\Component\Console\Question\ConfirmationQuestion;

class StoreValueToDefaultCommand extends Command
{
    /**
     * @var IteratorFactory
     */
    protected $iteratorFactory;

    /**
     * @var ProductMetadataInterface
     */
    protected $productMetaData;

    /**
     * @var ResourceConnection
     */
    private $resourceConnection;

    /**
     * Constructor
     *
     * @param IteratorFactory $iteratorFactory
     * @param ProductMetadataInterface $productMetaData
     * @param ResourceConnection $resourceConnection
     * @param string|null $name
     */
    public function __construct(
        IteratorFactory $iteratorFactory,
        ProductMetadataInterface $productMetaData,
        ResourceConnection $resourceConnection,
        ?string $name = null
    ) {
        parent::__construct($name);

        $this->iteratorFactory = $iteratorFactory;
        $this->productMetaData = $productMetaData;
        $this->resourceConnection = $resourceConnection;
    }

    /**
     * @inheritdoc
     */
    protected function configure(): void
    {
        $description = 'Set global value for product to that of the value at store view.';
        $this
            ->setName('eav:attributes:store-value-to-default')
            ->setDescription($description)
            ->addOption('dry-run')
            ->addOption('force')
            ->addOption(
                'store-id',
                null,
                InputOption::VALUE_OPTIONAL,
                'Store to run on',
                null
            )
            ->addOption(
                'attribute-id',
                null,
                InputOption::VALUE_OPTIONAL,
                'Attribute ID to clean up',
                null
            )
            ->addOption(
                'entity',
                null,
                InputOption::VALUE_OPTIONAL,
                'Set entity to cleanup (product or category)',
                'product'
            );
    }

    /**
     * @inheritdoc
     */
    public function execute(InputInterface $input, OutputInterface $output): int
    {
        $isDryRun = $input->getOption('dry-run');
        $isForce = $input->getOption('force');
        $storeId = $input->getOption('store-id');
        $attributeId = $input->getOption('attribute-id');
        $entity = $input->getOption('entity');

        if (!in_array($entity, ['product', 'category'])) {
            $output->writeln(
                '<error>Please specify the entity with --entity. Possible options are product or category</error>'
            );

            return Command::FAILURE;
        }

        if (!$isDryRun && !$isForce) {
            if (!$input->isInteractive()) {
                $output->writeln(
                    '<error>'
                    //phpcs:ignore Generic.Files.LineLength.TooLong
                    . 'ERROR: neither --dry-run nor --force options were supplied, and we are not running interactively.'
                    . '</error>'
                );

                return Command::FAILURE;
            }

            $output->writeln(
                '<info>WARNING: this is not a dry run. If you want to do a dry-run, add --dry-run.</info>'
            );
            $question = new ConfirmationQuestion('Are you sure you want to continue? [No] ', false);

            if (!$this->getHelper('question')->ask($input, $output, $question)) {
                return Command::FAILURE;
            }
        }

        if ($storeId === 0 || $storeId === '0') {
            $output->writeln('<error>Cannot run on default level!</error>');

            return Command::FAILURE;
        }

        if (!$storeId) {
            $output->writeln('<error>You must specify a store ID</error>');

            return Command::FAILURE;
        }

        if (!$attributeId) {
            $output->writeln('<error>You must specify an attribute ID</error>');

            return Command::FAILURE;
        }

        $dbRead = $this->resourceConnection->getConnection('core_read');
        $dbWrite = $this->resourceConnection->getConnection('core_write');
        $column = $this->productMetaData->getEdition() !== ProductMetadata::EDITION_NAME ? 'row_id' : 'entity_id';

        foreach (['varchar', 'int', 'decimal', 'text', 'datetime'] as $table) {
            $fullTableName = $this->resourceConnection->getTableName(sprintf('catalog_%s_entity_%s', $entity, $table));

            // Select the store-level values for the given store and attribute
            $query = $dbRead->select()
                ->from($fullTableName)
                ->where('store_id = ?', (int)$storeId)
                ->where('attribute_id = ?', (int)$attributeId)
                ->where('value IS NOT NULL');

            $iterator = $this->iteratorFactory->create();
            $iterator->walk($query, [
                function (array $result) use ($column, $dbWrite, $fullTableName, $isDryRun, $output): void {
                    $row = $result['row'];
                    $output->writeln(sprintf('Updating entity %s value: %s', $row[$column], $row['value']));

                    if (!$isDryRun) {
                        $dbWrite->insertOnDuplicate(
                            $fullTableName,
                            [
                                $column => $row[$column],
                                'attribute_id' => $row['attribute_id'],
                                'store_id' => 0,
                                'value' => $row['value'],
                            ],
                            ['value']
                        );
                    }
                }
            ]);
        }

        return Command::SUCCESS;
    }
}
