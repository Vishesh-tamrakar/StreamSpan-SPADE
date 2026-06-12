import os

required_files = [
    "00_project_overview.md", "01_directory_structure.md", "02_complete_execution_flow.md",
    "03_paper_to_code_mapping.md", "04_data_models.md", "05_input_generation.md",
    "06_kafka_pipeline.md", "07_flink_pipeline.md", "08_watermark_architecture.md",
    "09_structural_watermarks.md", "10_rmsd_algorithm.md", "11_adwin2_algorithm.md",
    "12_proposed_rmsd_adwin2_generator.md", "13_baseline_generators.md", 
    "14_data_structures_used.md", "15_window_processing.md", "16_metrics_and_statistics.md",
    "17_benchmarking_framework.md", "18_configuration_reference.md", 
    "19_class_by_class_breakdown.md", "20_end_to_end_example.md", 
    "21_troubleshooting_and_debugging.md", "22_faq_and_interview_questions.md", "README.md"
]

missing = []
for file in required_files:
    if not os.path.exists(os.path.join("explanation", file)):
        missing.append(file)

if missing:
    print(f"Missing files: {missing}")
else:
    print("All 24 required documentation files have been successfully generated.")
