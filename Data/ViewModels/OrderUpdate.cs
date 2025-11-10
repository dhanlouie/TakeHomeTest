using System.ComponentModel.DataAnnotations;

namespace Data.ViewModels
{
    public class OrderUpdate
    {
        [Required(ErrorMessage = "Product name is required.")]
        [StringLength(50)]
        public string Product { get; set; }

        [Required(ErrorMessage = "Quantity is required.")]
        public int Quantity { get; set; }

        [Required(ErrorMessage = "Price is required.")]
        [RegularExpression(@"^\$?\d+(\.(\d{2}))?$", ErrorMessage = "Invalid decimal format.")]
        public decimal Price { get; set; }
    }
}
